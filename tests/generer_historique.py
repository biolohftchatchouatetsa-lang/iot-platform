"""
Génère des mesures brutes pour les N jours précédant aujourd'hui (UTC) directement dans MongoDB,
afin de pouvoir démontrer le backfill Airflow sur des journées passées complètes.

    docker compose run --rm -v ./tests:/app/tests service-api python tests/generer_historique.py --jours 3

- 1 mesure toutes les 10 s par couple (capteur, type) : 30 x 8 640 = 259 200 mesures par jour ;
- même modèle de signal que le simulateur, et quelques pics anormaux ;
- quelques messages rejetés dans la DLQ (environ 0,1 %, sous le seuil de 2 %) ;
- idempotent : les clés uniques rendent une seconde exécution sans effet.
"""
import argparse
import math
import os
import random
from datetime import datetime, timedelta, timezone

from pymongo import InsertOne, MongoClient
from pymongo.errors import BulkWriteError

PROFILS = {"temperature": (22.0, 0.5), "humidite": (50.0, 2.0), "vibration": (30.0, 3.0)}
PAS_S = 10


def inserer(collection, docs):
    try:
        collection.bulk_write([InsertOne(d) for d in docs], ordered=False)
        return len(docs)
    except BulkWriteError as exc:
        return exc.details["nInserted"]  # les doublons (déjà présents) sont ignorés


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jours", type=int, default=3)
    args = parser.parse_args()

    db = MongoClient(os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")).get_default_database()
    aujourdhui = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    rng = random.Random(42)  # graine fixe : mêmes données à chaque exécution

    capteurs = {}
    for i in range(1, 11):
        for t, (base, amp) in PROFILS.items():
            capteurs[(f"capteur-{i}", t)] = (base * rng.uniform(0.9, 1.1), amp * rng.uniform(0.8, 1.2),
                                             rng.uniform(0, 2 * math.pi))

    for n in range(args.jours, 0, -1):
        debut = aujourdhui - timedelta(days=n)
        mesures, dlq = [], []
        for s in range(0, 86_400, PAS_S):
            instant = debut + timedelta(seconds=s)
            for (capteur, t), (base, amp, phase) in capteurs.items():
                v = base + amp * math.sin(2 * math.pi * s / 600 + phase) + rng.uniform(-0.2 * amp, 0.2 * amp)
                if rng.random() < 0.0005:
                    v += rng.choice((-1, 1)) * 4 * amp
                mesures.append({"capteur_id": capteur, "type": t, "valeur": round(v, 3), "event_time": instant,
                                "event_time_ms": int(instant.timestamp() * 1000), "source": "historique"})
            if s % 3600 == 0:  # 24 messages rejetés par jour
                dlq.append({"kafka_partition": -1, "kafka_offset": int(instant.timestamp()),
                            "message_brut": '{"capteur_id": "capteur-1", "valeur": "abc"}',
                            "cle": "capteur-1", "raison": "valeur_non_numerique", "recu_le": instant})
        nb = sum(inserer(db.mesures, mesures[i:i + 50_000]) for i in range(0, len(mesures), 50_000))
        nb_dlq = inserer(db.dlq, dlq)
        print(f"{debut:%Y-%m-%d} : {nb} mesures insérées / {len(mesures)} générées, {nb_dlq} messages DLQ")


if __name__ == "__main__":
    main()
