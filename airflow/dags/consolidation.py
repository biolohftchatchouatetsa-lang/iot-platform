"""
DAG iot_consolidation_quotidienne — consolidation batch de la journée J-1.

Planifié chaque jour à 02:00 UTC. Le run dont la logical date est le jour D traite la
journée calendaire D, de 00:00 (inclus) à D+1 00:00 (exclu) en UTC. Les bornes viennent
de la logical date et jamais de datetime.now() : rejouer un run (retry, backfill) traite
toujours la même journée.

    extract >> quality_check >> consolidate >> export_parquet

- extract        : mesures brutes de la journée -> fichier Parquet de travail (staging)
- quality_check  : volume >= 1000, valeurs dans les bornes physiques, taux de DLQ < 2 %
- consolidate    : statistiques par (capteur_id, type) -> upsert dans consolidations_quotidiennes
- export_parquet : consolidation du jour -> data-lake/consolidations/date=YYYY-MM-DD/

Idempotence de bout en bout : chaque tâche ÉCRASE ce qu'elle produit, et rien de ce qui
est écrit ne dépend de l'heure d'exécution. Rejouer une journée redonne exactement les
mêmes documents dans MongoDB et un seul fichier Parquet, identique octet pour octet.
"""
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from airflow import DAG
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.operators.python import PythonOperator
from pymongo import MongoClient, UpdateOne

log = logging.getLogger(__name__)

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
DATA_LAKE = Path(os.getenv("DATA_LAKE_DIR", "/opt/airflow/data-lake"))
FICHIER_ALERTES = Path(os.getenv("AIRFLOW_ALERT_LOG", "/opt/airflow/logs/alertes_airflow.log"))

VOLUME_MIN = 1000
TAUX_DLQ_MAX = 0.02
BORNES_PHYSIQUES = {  # identiques à celles du simulateur
    "temperature": (-40.0, 85.0),
    "humidite": (0.0, 100.0),
    "vibration": (0.0, 500.0),
}
SCHEMA_MESURES = pa.schema([
    ("capteur_id", pa.string()),
    ("type", pa.string()),
    ("valeur", pa.float64()),
    ("event_time", pa.timestamp("ms", tz="UTC")),
])


# --------------------------------------------------------------------------- utilitaires
def get_db():
    return MongoClient(MONGO_URL, retryWrites=True, serverSelectionTimeoutMS=15_000,
                       tz_aware=True).get_default_database()


def bornes_journee(jour: str) -> tuple[datetime, datetime]:
    debut = datetime.strptime(jour, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return debut, debut + timedelta(days=1)


def chemin_staging(jour: str) -> Path:
    return DATA_LAKE / "staging" / f"mesures_{jour}.parquet"


def chemin_export(jour: str) -> Path:
    return DATA_LAKE / "consolidations" / f"date={jour}" / "consolidation.parquet"


def ecrire_parquet_atomique(table: pa.Table, chemin: Path):
    """Écrit dans un fichier temporaire puis renomme : jamais de fichier à moitié écrit."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    temporaire = chemin.with_suffix(".tmp")
    pq.write_table(table, temporaire, compression="snappy")
    os.replace(temporaire, chemin)


def jour_du_run(context) -> str:
    return context["logical_date"].in_timezone("UTC").strftime("%Y-%m-%d")


# --------------------------------------------------------------------------- logique métier
def extraire(db, jour: str) -> dict:
    debut, fin = bornes_journee(jour)
    curseur = db.mesures.find(
        {"event_time": {"$gte": debut, "$lt": fin}},
        {"_id": 0, "capteur_id": 1, "type": 1, "valeur": 1, "event_time": 1},
        batch_size=50_000,
    ).sort([("capteur_id", 1), ("type", 1), ("event_time", 1)])  # ordre stable -> fichier reproductible

    chemin = chemin_staging(jour)
    chemin.parent.mkdir(parents=True, exist_ok=True)
    temporaire = chemin.with_suffix(".tmp")
    total, lot = 0, []
    # Écriture par lots de 100 000 lignes : la mémoire reste bornée même avec 5 M mesures/jour
    with pq.ParquetWriter(temporaire, SCHEMA_MESURES) as writer:
        for doc in curseur:
            lot.append(doc)
            if len(lot) == 100_000:
                writer.write_table(pa.Table.from_pylist(lot, schema=SCHEMA_MESURES))
                total, lot = total + len(lot), []
        if lot:
            writer.write_table(pa.Table.from_pylist(lot, schema=SCHEMA_MESURES))
            total += len(lot)

    if total == 0:
        temporaire.unlink(missing_ok=True)
        raise AirflowException(f"Aucune mesure trouvée pour la journée {jour} ({debut} -> {fin})")
    os.replace(temporaire, chemin)
    log.info("extract %s : %d mesures -> %s", jour, total, chemin)
    return {"jour": jour, "nb_mesures": total, "staging": str(chemin)}


def controler_qualite(db, jour: str) -> dict:
    table = pq.read_table(chemin_staging(jour))
    nb = table.num_rows
    erreurs = []

    if nb < VOLUME_MIN:
        erreurs.append(f"volume insuffisant : {nb} mesures (minimum {VOLUME_MIN})")

    for type_mesure, (vmin, vmax) in BORNES_PHYSIQUES.items():
        valeurs = table.filter(pc.equal(table["type"], type_mesure))["valeur"]
        hors_bornes = pc.sum(pc.or_(pc.less(valeurs, vmin), pc.greater(valeurs, vmax))).as_py() or 0
        if hors_bornes:
            erreurs.append(f"{hors_bornes} valeur(s) de {type_mesure} hors bornes physiques [{vmin}, {vmax}]")

    debut, fin = bornes_journee(jour)
    nb_dlq = db.dlq.count_documents({"recu_le": {"$gte": debut, "$lt": fin}})
    taux_dlq = nb_dlq / (nb + nb_dlq) if (nb + nb_dlq) else 0.0
    if taux_dlq >= TAUX_DLQ_MAX:
        erreurs.append(f"taux de DLQ de {taux_dlq:.2%} (maximum {TAUX_DLQ_MAX:.0%}) : {nb_dlq} messages rejetés")

    rapport = {"jour": jour, "nb_mesures": nb, "nb_dlq": nb_dlq, "taux_dlq": round(taux_dlq, 5)}
    if erreurs:
        # AirflowFailException : pas de retry, relancer ne corrigerait pas les données
        raise AirflowFailException(f"Contrôle qualité KO pour {jour} : " + " ; ".join(erreurs))
    log.info("quality_check %s OK : %s", jour, rapport)
    return rapport


def consolider(db, jour: str) -> int:
    table = pq.read_table(chemin_staging(jour))
    stats = table.group_by(["capteur_id", "type"]).aggregate([
        ("valeur", "mean"),
        ("valeur", "min"),
        ("valeur", "max"),
        ("valeur", "stddev", pc.VarianceOptions(ddof=1)),  # écart-type d'échantillon, comme Spark
        ("valeur", "count"),
    ]).sort_by([("capteur_id", "ascending"), ("type", "ascending")])

    debut, fin = bornes_journee(jour)
    nb_alertes = {
        (r["_id"]["c"], r["_id"]["t"]): r["n"]
        for r in db.alertes.aggregate([
            {"$match": {"event_time": {"$gte": debut, "$lt": fin}}},
            {"$group": {"_id": {"c": "$capteur_id", "t": "$type"}, "n": {"$sum": 1}}}])
    }

    operations = []
    for ligne in stats.to_pylist():
        cle = {"date": jour, "capteur_id": ligne["capteur_id"], "type": ligne["type"]}
        operations.append(UpdateOne(cle, {"$set": {
            "moyenne": round(ligne["valeur_mean"], 6),
            "minimum": ligne["valeur_min"],
            "maximum": ligne["valeur_max"],
            "ecart_type": round(ligne["valeur_stddev"], 6) if ligne["valeur_stddev"] is not None else None,
            "nb_mesures": ligne["valeur_count"],
            "nb_alertes": nb_alertes.get((ligne["capteur_id"], ligne["type"]), 0),
        }}, upsert=True))
    if operations:
        db.consolidations_quotidiennes.bulk_write(operations, ordered=False)
    log.info("consolidate %s : %d couples (capteur, type)", jour, len(operations))
    return len(operations)


def exporter(db, jour: str) -> str:
    documents = list(db.consolidations_quotidiennes.find(
        {"date": jour}, {"_id": 0}).sort([("capteur_id", 1), ("type", 1)]))
    if not documents:
        raise AirflowException(f"Aucune consolidation à exporter pour {jour}")
    colonnes = ["date", "capteur_id", "type", "moyenne", "minimum", "maximum",
                "ecart_type", "nb_mesures", "nb_alertes"]
    table = pa.Table.from_pylist([{c: d.get(c) for c in colonnes} for d in documents])
    chemin = chemin_export(jour)
    ecrire_parquet_atomique(table, chemin)  # même chemin à chaque run -> un seul fichier par jour
    chemin_staging(jour).unlink(missing_ok=True)  # le fichier de travail n'est plus utile
    log.info("export_parquet %s : %d lignes -> %s", jour, table.num_rows, chemin)
    return str(chemin)


# --------------------------------------------------------------------------- callbacks Airflow
def alerte_echec(context):
    """Appelée uniquement après l'échec DÉFINITIF d'une tâche (retries épuisés)."""
    ti = context["task_instance"]
    ligne = (f"{datetime.now(timezone.utc).isoformat()} ECHEC dag={ti.dag_id} tache={ti.task_id} "
             f"jour={jour_du_run(context)} essai={ti.try_number} "
             f"erreur={str(context.get('exception')).replace(chr(10), ' ')} log={ti.log_url}\n")
    FICHIER_ALERTES.parent.mkdir(parents=True, exist_ok=True)
    with open(FICHIER_ALERTES, "a", encoding="utf-8") as f:
        f.write(ligne)
    log.error("Alerte écrite dans %s : %s", FICHIER_ALERTES, ligne.strip())


def tache_extract(**context):
    return extraire(get_db(), jour_du_run(context))


def tache_quality_check(**context):
    return controler_qualite(get_db(), jour_du_run(context))


def tache_consolidate(**context):
    return consolider(get_db(), jour_du_run(context))


def tache_export_parquet(**context):
    return exporter(get_db(), jour_du_run(context))


# --------------------------------------------------------------------------- DAG
default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,   # 30 s, puis environ 60 s
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": alerte_echec,
}

with DAG(
    dag_id="iot_consolidation_quotidienne",
    description="Consolidation quotidienne des mesures IoT (J-1) et export Parquet",
    schedule="0 2 * * *",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    # catchup=False : au premier déploiement, Airflow ne lance pas d'office un run pour chaque
    # jour depuis start_date. Le rattrapage se fait explicitement avec "airflow dags backfill".
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["iot", "batch"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=tache_extract)
    quality_check = PythonOperator(task_id="quality_check", python_callable=tache_quality_check)
    consolidate = PythonOperator(task_id="consolidate", python_callable=tache_consolidate)
    export_parquet = PythonOperator(task_id="export_parquet", python_callable=tache_export_parquet)

    extract >> quality_check >> consolidate >> export_parquet
