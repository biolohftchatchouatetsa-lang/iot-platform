"""
Injection de cas limites dans le topic iot.mesures (partie 2.2).

Lancement (depuis la racine du projet, pipeline démarré) :
    docker compose run --rm service-edge-cases

Catégories injectées et comportement attendu du pipeline :
  tardif        event_time en retard de 5 à 45 s   -> intégré à sa fenêtre (retard < watermark de 1 min)
  tres_tardif   event_time en retard de 2 à 3 min  -> écarté par le watermark
  desordonne    event_time non monotone pour un même capteur -> chaque mesure rejoint sa fenêtre
  doublon       même message publié deux fois     -> neutralisé (upsert idempotent / clé unique)
  malforme      champ manquant, valeur non numérique, JSON invalide... -> collection dlq

Chaque envoi est tracé (catégorie, partition, offset, contenu) dans la console et dans
tests/traces/inject_<horodatage>.log : c'est la trace d'exécution demandée dans les livrables.
"""
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")

TRACE_DIR = Path(__file__).parent / "traces"
TRACE_DIR.mkdir(exist_ok=True)
TRACE_FILE = TRACE_DIR / f"inject_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.log"

VALEURS_NOMINALES = {"temperature": 22.0, "humidite": 50.0, "vibration": 30.0}

producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
trace = open(TRACE_FILE, "w", encoding="utf-8")
compteurs: dict[str, int] = {}


def ecrire(ligne: str):
    print(ligne, flush=True)
    trace.write(ligne + "\n")


def maintenant_ms() -> int:
    return time.time_ns() // 1_000_000


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def envoyer(categorie: str, cle: str | None, valeur: bytes, detail: str = ""):
    def rapport(err, msg):
        etat = f"ERREUR {err}" if err else f"partition={msg.partition()} offset={msg.offset()}"
        ecrire(f"[{categorie:<11}] {etat:<26} {detail:<38} {valeur.decode(errors='replace')}")

    producer.produce(TOPIC, key=cle.encode() if cle else None, value=valeur, on_delivery=rapport)
    producer.poll(0)
    compteurs[categorie] = compteurs.get(categorie, 0) + 1


def mesure(capteur: str, type_mesure: str, event_time: int) -> dict:
    valeur = round(VALEURS_NOMINALES[type_mesure] + random.gauss(0, 0.3), 3)
    return {"capteur_id": capteur, "type": type_mesure, "valeur": valeur, "event_time": event_time}


def injecter_tardifs(n=10):
    for _ in range(n):
        retard_s = random.randint(5, 45)
        m = mesure(f"capteur-{random.randint(1, 10)}", random.choice(list(VALEURS_NOMINALES)),
                   maintenant_ms() - retard_s * 1000)
        envoyer("tardif", m["capteur_id"], json.dumps(m).encode(),
                f"retard={retard_s}s event_time={iso(m['event_time'])}")


def injecter_tres_tardifs(n=5):
    for _ in range(n):
        retard_s = random.randint(120, 180)
        m = mesure(f"capteur-{random.randint(1, 10)}", random.choice(list(VALEURS_NOMINALES)),
                   maintenant_ms() - retard_s * 1000)
        envoyer("tres_tardif", m["capteur_id"], json.dumps(m).encode(),
                f"retard={retard_s}s event_time={iso(m['event_time'])}")


def injecter_desordonnes():
    # Pour capteur-3 / temperature : t, t-4s, t-2s, t-6s, t-1s -> event_time non monotone
    base = maintenant_ms()
    for decalage_s in (0, -4, -2, -6, -1):
        m = mesure("capteur-3", "temperature", base + decalage_s * 1000)
        envoyer("desordonne", m["capteur_id"], json.dumps(m).encode(),
                f"decalage={decalage_s:+d}s event_time={iso(m['event_time'])}")


def injecter_doublons(n=5):
    for _ in range(n):
        m = mesure(f"capteur-{random.randint(1, 10)}", random.choice(list(VALEURS_NOMINALES)),
                   maintenant_ms() - 2000)
        brut = json.dumps(m).encode()
        envoyer("doublon", m["capteur_id"], brut, "envoi 1/2")
        envoyer("doublon", m["capteur_id"], brut, "envoi 2/2 (identique)")


def injecter_malformes():
    t = maintenant_ms()
    cas = [
        ("champ valeur manquant", "capteur-5",
         json.dumps({"capteur_id": "capteur-5", "type": "humidite", "event_time": t}).encode()),
        ("champ capteur_id manquant", None,
         json.dumps({"type": "vibration", "valeur": 31.2, "event_time": t}).encode()),
        ("valeur non numérique", "capteur-6",
         json.dumps({"capteur_id": "capteur-6", "type": "temperature", "valeur": "abc", "event_time": t}).encode()),
        ("valeur nulle", "capteur-7",
         json.dumps({"capteur_id": "capteur-7", "type": "humidite", "valeur": None, "event_time": t}).encode()),
        ("type inconnu", "capteur-8",
         json.dumps({"capteur_id": "capteur-8", "type": "pression", "valeur": 1013.0, "event_time": t}).encode()),
        ("event_time non numérique", "capteur-9",
         json.dumps({"capteur_id": "capteur-9", "type": "vibration", "valeur": 29.0, "event_time": "hier"}).encode()),
        ("JSON invalide", "capteur-2", b'{"capteur_id": "capteur-2", "type": "temperature", "valeur": 21.'),
        ("pas du JSON", "capteur-4", b"ceci n'est pas du JSON"),
    ]
    for detail, cle, brut in cas:
        envoyer("malforme", cle, brut, detail)


def main():
    ecrire(f"# Injection de cas limites -> {BOOTSTRAP} / {TOPIC} — {datetime.now(timezone.utc).isoformat()}")
    injecter_tardifs()
    injecter_tres_tardifs()
    injecter_desordonnes()
    injecter_doublons()
    injecter_malformes()
    restants = producer.flush(15)
    ecrire(f"# Résumé : {compteurs} — non confirmés : {restants}")
    ecrire(f"# Trace écrite dans {TRACE_FILE.relative_to(Path(__file__).parent.parent)}")
    trace.close()


if __name__ == "__main__":
    main()
