"""
Job Spark Structured Streaming : iot.mesures (Kafka) -> MongoDB.

Deux requêtes de streaming tournent en parallèle sur le même flux Kafka :

1. "brut" (sans état, micro-batch toutes les 5 s)
   - valide chaque message ; les messages malformés partent dans la collection `dlq`
     avec le message brut, la raison du rejet et un horodatage (le job ne crashe jamais) ;
   - écrit les mesures valides dans `mesures` (upsert sur la clé naturelle -> doublons absorbés) ;
   - détecte les anomalies : |v - moyenne| > 2 x écart-type, la référence étant la dernière
     fenêtre COMPLÈTE (finalisée par le watermark) qui se termine avant la mesure.

2. "agregats" (avec état)
   - watermark de 1 min sur event_time + dédoublonnage des doublons stricts ;
   - fenêtres glissantes de 30 s, pas de 10 s, par couple (capteur_id, type) ;
   - mode append : une fenêtre n'est émise qu'une fois close par le watermark,
     donc ses valeurs sont définitives ;
   - upsert idempotent dans `agregats` sur (capteur_id, type, fenetre_debut) ;
   - résolution des alertes : une alerte active passe à "resolue" dès qu'une fenêtre
     complète postérieure ne contient plus aucune valeur hors seuil.

Garanties : chaque requête a son checkpoint (offsets Kafka + état des fenêtres) sur un
volume persistant. Après un docker kill, le job reprend au dernier micro-batch validé ;
le micro-batch interrompu est rejoué (at-least-once) et les upserts rendent ce rejeu
sans effet (effectively-once).

Passage à l'échelle : avec SPARK_INSTANCES=N, l'instance i ne lit que les partitions
p telles que p % N == i - 1. Comme la clé Kafka est capteur_id, toutes les mesures d'un
capteur sont traitées par une seule instance.
"""
import json
import logging
import os
import re
import socket
import sys
from collections import defaultdict
from datetime import datetime, timezone

from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne
from pymongo.errors import BulkWriteError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

logging.basicConfig(level=logging.INFO, format="%(asctime)s [spark-job] %(levelname)s %(message)s")
log = logging.getLogger("streaming")
logging.getLogger("py4j").setLevel(logging.WARNING)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")
TRIGGER = os.getenv("SPARK_TRIGGER", "5 seconds")

TYPES_VALIDES = ["temperature", "humidite", "vibration"]
FENETRE, PAS, WATERMARK = "30 seconds", "10 seconds", "1 minute"
SEUIL_SIGMA = 2.0
MIN_OBSERVATIONS = 5
# Une fenêtre de référence doit être couverte par les données sur au moins 80 % de sa durée.
# Sinon (démarrage du flux, reprise après panne) elle ne contient qu'un morceau du signal :
# son écart-type est sous-estimé et des valeurs normales passeraient pour des anomalies.
COUVERTURE_MIN_S = 24.0


# --------------------------------------------------------------------------- utilitaires
def ms_vers_datetime(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


_db = None


def get_db():
    """Connexion MongoDB unique (côté driver). pymongo gère le pool et la reconnexion."""
    global _db
    if _db is None:
        client = MongoClient(MONGO_URL, retryWrites=True, serverSelectionTimeoutMS=15_000, tz_aware=True)
        _db = client.get_default_database()
    return _db


def creer_index(db):
    """Idempotent : créer un index qui existe déjà ne fait rien."""
    db.agregats.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("fenetre_debut", ASCENDING)],
                             unique=True, name="uniq_capteur_type_fenetre")
    db.agregats.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("fenetre_debut", DESCENDING)],
                             name="idx_api_agregats")
    db.mesures.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("event_time", ASCENDING)],
                            unique=True, name="uniq_mesure")
    db.mesures.create_index([("event_time", ASCENDING)], name="idx_mesures_event_time")
    db.alertes.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("event_time", ASCENDING)],
                            unique=True, name="uniq_alerte")
    db.alertes.create_index([("statut", ASCENDING), ("detectee_le", DESCENDING)], name="idx_alertes_statut")
    db.dlq.create_index([("kafka_partition", ASCENDING), ("kafka_offset", ASCENDING)],
                        unique=True, name="uniq_dlq_message")
    db.consolidations_quotidiennes.create_index(
        [("date", ASCENDING), ("capteur_id", ASCENDING), ("type", ASCENDING)],
        unique=True, name="uniq_consolidation")


def ecrire_en_masse(collection, operations, libelle: str):
    """bulk_write non ordonné ; une collision de clé unique (11000) = doublon déjà présent, ignorée."""
    if not operations:
        return
    try:
        collection.bulk_write(operations, ordered=False)
    except BulkWriteError as exc:
        autres = [e for e in exc.details.get("writeErrors", []) if e.get("code") != 11000]
        if autres:
            raise
        log.info("%s : %d doublon(s) ignoré(s)", libelle, len(exc.details["writeErrors"]))


def identifier_instance() -> tuple[int, int]:
    """Renvoie (index de l'instance à partir de 1, nombre total d'instances)."""
    total = int(os.getenv("SPARK_INSTANCES", "1"))
    index = os.getenv("SPARK_INSTANCE_INDEX")
    if index is None:
        # Avec "docker compose --scale", les conteneurs s'appellent <projet>-service-spark-1, -2...
        # Le DNS interne de Docker répond aux requêtes inverses (IP -> nom du conteneur).
        try:
            ip = socket.gethostbyname(socket.gethostname())
            nom = socket.gethostbyaddr(ip)[0].split(".")[0]
            correspondance = re.search(r"-(\d+)$", nom)
            index = correspondance.group(1) if correspondance else None
            log.info("Nom du conteneur résolu : %s", nom)
        except OSError as exc:
            log.warning("Résolution inverse impossible (%s)", exc)
    if index is None:
        if total > 1:
            sys.exit("Impossible de déterminer l'index de l'instance : définir SPARK_INSTANCE_INDEX")
        index = 1
    index = int(index)
    if not 1 <= index <= total:
        sys.exit(f"Instance {index} mais SPARK_INSTANCES={total} : aligner --scale et SPARK_INSTANCES")
    return index, total


# --------------------------------------------------------------------------- parsing
SCHEMA_TEXTE = T.StructType([T.StructField(nom, T.StringType()) for nom in
                             ("capteur_id", "type", "valeur", "event_time")])


def parser(source: DataFrame) -> DataFrame:
    """
    Entrée : cle, message_brut, kafka_partition, kafka_offset, kafka_timestamp_ms.
    Tous les champs sont lus en texte puis convertis explicitement : un champ de type
    inattendu devient un rejet motivé au lieu d'un null silencieux ou d'un crash.
    """
    p = F.from_json("message_brut", SCHEMA_TEXTE)
    valeur = p["valeur"].cast("double")
    event_time_ms = p["event_time"].cast("long")
    json_ok = F.get_json_object("message_brut", "$").isNotNull()

    raison = (
        F.when(~json_ok, "json_invalide")
        .when(p["capteur_id"].isNull(), "champ_manquant:capteur_id")
        .when(p["type"].isNull(), "champ_manquant:type")
        .when(p["valeur"].isNull(), "champ_manquant_ou_nul:valeur")
        .when(p["event_time"].isNull(), "champ_manquant:event_time")
        .when(~p["type"].isin(TYPES_VALIDES), "type_inconnu")
        .when(valeur.isNull() | F.isnan(valeur), "valeur_non_numerique")
        .when(event_time_ms.isNull(), "event_time_invalide")
    )
    return source.select(
        "cle", "message_brut", "kafka_partition", "kafka_offset", "kafka_timestamp_ms",
        p["capteur_id"].alias("capteur_id"),
        p["type"].alias("type"),
        valeur.alias("valeur"),
        event_time_ms.alias("event_time_ms"),
        F.timestamp_millis(event_time_ms).alias("event_time"),
        raison.alias("raison_rejet"),
    )


# --------------------------------------------------------------------------- requête 1 : brut + DLQ + détection
def traiter_brut(batch_df: DataFrame, batch_id: int):
    lignes = batch_df.drop("event_time").collect()
    if not lignes:
        return
    db = get_db()
    maintenant = datetime.now(timezone.utc)

    ops_mesures, ops_dlq, valides = [], [], []
    for r in lignes:
        if r.raison_rejet:
            ops_dlq.append(UpdateOne(
                {"kafka_partition": r.kafka_partition, "kafka_offset": r.kafka_offset},
                {"$setOnInsert": {
                    "message_brut": r.message_brut,
                    "cle": r.cle,
                    "raison": r.raison_rejet,
                    "kafka_timestamp": ms_vers_datetime(r.kafka_timestamp_ms) if r.kafka_timestamp_ms else None,
                    "recu_le": maintenant,
                }},
                upsert=True))
        else:
            mesure = {"capteur_id": r.capteur_id, "type": r.type, "valeur": r.valeur,
                      "event_time": ms_vers_datetime(r.event_time_ms), "event_time_ms": r.event_time_ms}
            ops_mesures.append(UpdateOne(
                {k: mesure[k] for k in ("capteur_id", "type", "event_time")},
                {"$setOnInsert": {**mesure, "kafka_partition": r.kafka_partition,
                                  "kafka_offset": r.kafka_offset}},
                upsert=True))
            valides.append(mesure)

    ecrire_en_masse(db.dlq, ops_dlq, "dlq")
    ecrire_en_masse(db.mesures, ops_mesures, "mesures")
    nb_alertes = detecter_anomalies(db, valides, maintenant)
    log.info("batch brut %d : %d valides, %d rejetés (dlq), %d anomalie(s)",
             batch_id, len(valides), len(ops_dlq), nb_alertes)


def detecter_anomalies(db, mesures: list[dict], maintenant: datetime) -> int:
    """
    Règles (spécification 3.2) :
    - référence = dernière fenêtre complète se terminant avant la mesure (la valeur testée
      n'en fait donc pas partie et n'influence pas son propre seuil). "Complète" = finalisée
      par le watermark ET couverte par les données sur au moins 80 % de sa durée ;
    - aucune détection si la référence a moins de 5 observations ;
    - aucune alerte si l'écart-type de référence vaut 0 (signal constant).
    """
    par_couple = defaultdict(list)
    for m in mesures:
        par_couple[(m["capteur_id"], m["type"])].append(m)

    operations = []
    for (capteur_id, type_mesure), liste in par_couple.items():
        t_max = max(m["event_time"] for m in liste)
        # Les 12 dernières fenêtres finalisées (2 min) suffisent pour couvrir les retards admis
        references = list(db.agregats.find(
            {"capteur_id": capteur_id, "type": type_mesure, "fenetre_fin": {"$lte": t_max},
             "couverture_s": {"$gte": COUVERTURE_MIN_S}},
            sort=[("fenetre_debut", DESCENDING)], limit=12))
        for m in liste:
            ref = next((r for r in references if r["fenetre_fin"] <= m["event_time"]), None)
            if ref is None or ref["nb_mesures"] < MIN_OBSERVATIONS:
                continue
            sigma = ref.get("ecart_type")
            if not sigma:  # None (1 seule mesure) ou 0 (signal constant)
                continue
            ecart = abs(m["valeur"] - ref["moyenne"])
            if ecart <= SEUIL_SIGMA * sigma:
                continue
            operations.append(UpdateOne(
                {"capteur_id": capteur_id, "type": type_mesure, "event_time": m["event_time"]},
                {"$setOnInsert": {
                    "valeur": m["valeur"],
                    "event_time_ms": m["event_time_ms"],
                    "ecart": round(ecart, 4),
                    "seuil": round(SEUIL_SIGMA * sigma, 4),
                    "z_score": round(ecart / sigma, 2),
                    "reference": {k: ref[k] for k in
                                  ("fenetre_debut", "fenetre_fin", "moyenne", "ecart_type", "nb_mesures")},
                    "statut": "active",
                    "detectee_le": maintenant,
                    "resolue_le": None,
                }},
                upsert=True))
            log.warning("ANOMALIE %s/%s valeur=%.3f moyenne_ref=%.3f sigma_ref=%.3f (z=%.1f)",
                        capteur_id, type_mesure, m["valeur"], ref["moyenne"], sigma, ecart / sigma)
    ecrire_en_masse(db.alertes, operations, "alertes")
    return len(operations)


# --------------------------------------------------------------------------- requête 2 : agrégats fenêtrés
def calculer_agregats(valides: DataFrame) -> DataFrame:
    return (
        valides
        .withWatermark("event_time", WATERMARK)
        # Doublons stricts (même capteur, type, event_time) éliminés avant le calcul :
        # sans cela un message publié deux fois compterait double dans la moyenne.
        .dropDuplicatesWithinWatermark(["capteur_id", "type", "event_time_ms"])
        .groupBy(
            F.col("capteur_id"),
            F.col("type"),
            F.window(F.col("event_time"), FENETRE, PAS))
        .agg(
            F.avg("valeur").alias("moyenne"),
            F.min("valeur").alias("minimum"),
            F.max("valeur").alias("maximum"),
            F.stddev("valeur").alias("ecart_type"),
            F.count("*").alias("nb_mesures"),
            F.min("event_time_ms").alias("premiere_ms"),
            F.max("event_time_ms").alias("derniere_ms"))
        .select(
            "capteur_id", "type",
            F.unix_millis(F.col("window.start")).alias("fenetre_debut_ms"),
            F.unix_millis(F.col("window.end")).alias("fenetre_fin_ms"),
            "moyenne", "minimum", "maximum", "ecart_type", "nb_mesures",
            ((F.col("derniere_ms") - F.col("premiere_ms")) / 1000).alias("couverture_s"))
    )


def ecrire_agregats(batch_df: DataFrame, batch_id: int):
    lignes = batch_df.collect()
    if not lignes:
        return
    db = get_db()
    maintenant = datetime.now(timezone.utc)

    operations = []
    derniere_fenetre = {}
    for r in lignes:
        debut, fin = ms_vers_datetime(r.fenetre_debut_ms), ms_vers_datetime(r.fenetre_fin_ms)
        operations.append(UpdateOne(
            {"capteur_id": r.capteur_id, "type": r.type, "fenetre_debut": debut},
            {"$set": {
                "fenetre_fin": fin,
                "moyenne": r.moyenne,
                "minimum": r.minimum,
                "maximum": r.maximum,
                "ecart_type": r.ecart_type,
                "nb_mesures": r.nb_mesures,
                "couverture_s": r.couverture_s,
                "maj_le": maintenant,
            }},
            upsert=True))
        couple = (r.capteur_id, r.type)
        if couple not in derniere_fenetre or debut > derniere_fenetre[couple][0]:
            derniere_fenetre[couple] = (debut, fin)
    ecrire_en_masse(db.agregats, operations, "agregats")

    nb_resolues = resoudre_alertes(db, derniere_fenetre, maintenant)
    log.info("batch agregats %d : %d fenêtre(s) finalisée(s), %d alerte(s) résolue(s)",
             batch_id, len(operations), nb_resolues)


def resoudre_alertes(db, derniere_fenetre: dict, maintenant: datetime) -> int:
    """Une alerte active est résolue dès qu'une fenêtre complète postérieure ne contient
    aucune valeur hors seuil pour le même couple (capteur_id, type)."""
    total = 0
    for (capteur_id, type_mesure), (debut, fin) in derniere_fenetre.items():
        filtre_couple = {"capteur_id": capteur_id, "type": type_mesure}
        if db.alertes.count_documents({**filtre_couple, "event_time": {"$gte": debut, "$lt": fin}}):
            continue  # la fenêtre contient encore une valeur hors seuil
        resultat = db.alertes.update_many(
            {**filtre_couple, "statut": "active", "event_time": {"$lt": debut}},
            {"$set": {"statut": "resolue", "resolue_le": maintenant, "resolue_par_fenetre": debut}})
        total += resultat.modified_count
    return total


# --------------------------------------------------------------------------- assemblage
def lire_kafka(spark: SparkSession, partitions: list[int]) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        # "assign" (et non "subscribe") : l'instance ne lit que SES partitions
        .option("assign", json.dumps({KAFKA_TOPIC: partitions}))
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 20_000)
        .load()
        .select(
            F.col("key").cast("string").alias("cle"),
            F.col("value").cast("string").alias("message_brut"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.unix_millis(F.col("timestamp")).alias("kafka_timestamp_ms"))
    )


def demarrer_requetes(source: DataFrame, checkpoint_base: str, trigger: str = TRIGGER):
    parse = parser(source)
    valides = parse.filter(F.col("raison_rejet").isNull()).select(
        "capteur_id", "type", "valeur", "event_time", "event_time_ms")

    requete_brut = (
        parse.writeStream
        .queryName("brut")
        .foreachBatch(traiter_brut)
        .option("checkpointLocation", f"{checkpoint_base}/brut")
        .trigger(processingTime=trigger)
        .start())

    requete_agregats = (
        calculer_agregats(valides).writeStream
        .queryName("agregats")
        .outputMode("append")
        .foreachBatch(ecrire_agregats)
        .option("checkpointLocation", f"{checkpoint_base}/agregats")
        .trigger(processingTime=trigger)
        .start())
    return requete_brut, requete_agregats


def main():
    index, total = identifier_instance()
    partitions = [p for p in range(KAFKA_PARTITIONS) if p % total == index - 1]
    # Un répertoire de checkpoint par instance : deux processus ne doivent jamais écrire
    # dans le même checkpoint. Le nombre total fait partie du chemin, car changer N
    # change la répartition des partitions.
    checkpoint_base = f"{CHECKPOINT_DIR}/instance-{index}-sur-{total}"
    log.info("Instance %d/%d -> partitions %s, checkpoint %s", index, total, partitions, checkpoint_base)

    creer_index(get_db())

    spark = (SparkSession.builder.appName(f"iot-streaming-{index}")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    demarrer_requetes(lire_kafka(spark, partitions), checkpoint_base)
    try:
        spark.streams.awaitAnyTermination()
    except Exception:
        log.exception("Une requête de streaming a échoué : arrêt (le conteneur sera relancé)")
        sys.exit(1)


if __name__ == "__main__":
    main()
