"""
Simulateur de capteurs IoT -> Kafka (topic iot.mesures).

Toutes les PRODUCER_INTERVAL_MS (500 ms par défaut), chaque capteur publie une mesure
pour chacun des trois types (temperature, humidite, vibration).

- Clé Kafka = capteur_id : toutes les mesures d'un capteur vont dans la même partition,
  donc chez la même instance de traitement, dans l'ordre.
- event_time = instant de la mesure côté capteur (temps événementiel, en ms).
- Une anomalie (pic de valeur) est injectée toutes les ANOMALY_EVERY_S secondes
  (20 s par défaut, donc au moins une par minute, cf. spécification 3.2).
"""
import json
import logging
import os
import random
import signal
import time

from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [producer] %(levelname)s %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
NB_CAPTEURS = int(os.getenv("NB_CAPTEURS", "10"))
INTERVAL_S = int(os.getenv("PRODUCER_INTERVAL_MS", "500")) / 1000
ANOMALY_EVERY_S = float(os.getenv("ANOMALY_EVERY_S", "20"))

# type -> (valeur nominale, bruit gaussien par pas, borne physique min, borne physique max, unité)
PROFILS = {
    "temperature": (22.0, 0.15, -40.0, 85.0, "°C"),
    "humidite":    (50.0, 0.50,   0.0, 100.0, "%"),
    "vibration":   (30.0, 0.80,   0.0, 500.0, "Hz"),
}
AMPLITUDE_ANOMALIE = 12  # le pic vaut 12 fois le bruit : très au-delà du seuil de 2 écarts-types


class SimulateurCapteur:
    """Marche aléatoire avec rappel vers une valeur de base propre à chaque capteur."""

    def __init__(self, capteur_id: str):
        self.capteur_id = capteur_id
        self.base = {t: p[0] + random.uniform(-p[0] * 0.1, p[0] * 0.1) for t, p in PROFILS.items()}
        self.valeur = dict(self.base)

    def mesurer(self, type_mesure: str, anomalie: bool = False) -> float:
        _, bruit, vmin, vmax, _ = PROFILS[type_mesure]
        v = self.valeur[type_mesure]
        v += 0.1 * (self.base[type_mesure] - v) + random.gauss(0, bruit)  # rappel + bruit
        self.valeur[type_mesure] = v
        if anomalie:  # pic ponctuel, non mémorisé dans l'état du capteur
            v += random.choice((-1, 1)) * AMPLITUDE_ANOMALIE * bruit
        return round(min(max(v, vmin), vmax), 3)


def callback_livraison(err, msg):
    if err is not None:
        log.error("Échec définitif de livraison (clé=%s) : %s", msg.key(), err)


def creer_producer() -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "iot-simulateur",
        # Fiabilité : accusé de réception de toutes les répliques, et producteur idempotent
        # -> les renvois automatiques après une coupure réseau ne créent pas de doublon dans Kafka.
        "acks": "all",
        "enable.idempotence": True,
        # Reconnexion automatique avec backoff exponentiel si le broker devient injoignable
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10_000,
        # Les messages restent en tampon jusqu'à 2 min avant d'être déclarés en échec
        "message.timeout.ms": 120_000,
        "linger.ms": 20,
    })


def main():
    producer = creer_producer()
    capteurs = [SimulateurCapteur(f"capteur-{i}") for i in range(1, NB_CAPTEURS + 1)]

    en_marche = True

    def arreter(signum, _frame):
        nonlocal en_marche
        log.info("Signal %s reçu, arrêt propre en cours", signum)
        en_marche = False

    signal.signal(signal.SIGTERM, arreter)
    signal.signal(signal.SIGINT, arreter)

    log.info("Démarrage : %d capteurs x %d types, toutes les %.0f ms -> %s/%s",
             NB_CAPTEURS, len(PROFILS), INTERVAL_S * 1000, BOOTSTRAP, TOPIC)

    prochaine_anomalie = time.monotonic() + ANOMALY_EVERY_S
    prochain_tick = time.monotonic()
    nb_envoyes = 0

    while en_marche:
        # Choix éventuel du couple (capteur, type) qui portera l'anomalie de ce tick
        cible = None
        if time.monotonic() >= prochaine_anomalie:
            cible = (random.choice(capteurs).capteur_id, random.choice(list(PROFILS)))
            prochaine_anomalie += ANOMALY_EVERY_S

        for capteur in capteurs:
            for type_mesure in PROFILS:
                anomalie = cible == (capteur.capteur_id, type_mesure)
                mesure = {
                    "capteur_id": capteur.capteur_id,
                    "type": type_mesure,
                    "valeur": capteur.mesurer(type_mesure, anomalie),
                    "event_time": time.time_ns() // 1_000_000,  # temps ÉVÉNEMENTIEL (ms)
                }
                if anomalie:
                    log.info("Anomalie injectée : %s", mesure)
                while True:
                    try:
                        producer.produce(
                            TOPIC,
                            key=mesure["capteur_id"].encode(),  # <- clé de partitionnement
                            value=json.dumps(mesure).encode(),
                            on_delivery=callback_livraison,
                        )
                        break
                    except BufferError:
                        # Tampon local plein (broker injoignable) : on attend qu'il se vide
                        producer.poll(1)
                nb_envoyes += 1

        producer.poll(0)  # déclenche les callbacks de livraison
        if nb_envoyes % 1200 == 0:  # ~ toutes les 20 s
            log.info("%d mesures envoyées", nb_envoyes)

        # Cadence fixe : on vise le tick suivant, sans dérive cumulée
        prochain_tick += INTERVAL_S
        time.sleep(max(0.0, prochain_tick - time.monotonic()))

    restants = producer.flush(10)
    log.info("Arrêt. %d mesures envoyées, %d non confirmées", nb_envoyes, restants)


if __name__ == "__main__":
    main()
