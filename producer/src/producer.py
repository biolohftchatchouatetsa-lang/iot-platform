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
import math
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

# type -> (valeur nominale, amplitude du cycle, borne physique min, borne physique max, unité)
PROFILS = {
    "temperature": (22.0, 0.5,  -40.0,  85.0, "°C"),
    "humidite":    (50.0, 2.0,    0.0, 100.0, "%"),
    "vibration":   (30.0, 3.0,    0.0, 500.0, "Hz"),
}
PERIODE_CYCLE_S = 10.0     # cycle de régulation : 3 cycles complets par fenêtre de 30 s
PART_BRUIT = 0.2           # bruit uniforme de ±20 % de l'amplitude du cycle
AMPLITUDE_ANOMALIE = 4.0   # pic de 4 fois l'amplitude : environ 5,6 écarts-types

# Pourquoi pas un simple bruit gaussien ? Avec la règle |v - moyenne| > 2σ, une loi normale
# place environ 4,6 % des valeurs NORMALES au-delà du seuil : des dizaines de fausses alertes
# par minute, et des alertes jamais résolues. Le signal choisi ici (cycle sinusoïdal + bruit
# uniforme borné) ne s'écarte jamais de plus de ~1,7σ de sa moyenne : seuls les vrais pics
# déclenchent une alerte.


class SimulateurCapteur:
    """Valeur = base propre au capteur + cycle de régulation périodique + petit bruit borné."""

    def __init__(self, capteur_id: str):
        self.capteur_id = capteur_id
        self.base, self.amplitude, self.phase = {}, {}, {}
        for t, (nominal, amplitude, *_rest) in PROFILS.items():
            self.base[t] = nominal * random.uniform(0.9, 1.1)
            self.amplitude[t] = amplitude * random.uniform(0.8, 1.2)
            self.phase[t] = random.uniform(0, 2 * math.pi)

    def mesurer(self, type_mesure: str, instant_s: float, anomalie: bool = False) -> float:
        _, _, vmin, vmax, _ = PROFILS[type_mesure]
        a = self.amplitude[type_mesure]
        v = (self.base[type_mesure]
             + a * math.sin(2 * math.pi * instant_s / PERIODE_CYCLE_S + self.phase[type_mesure])
             + random.uniform(-PART_BRUIT * a, PART_BRUIT * a))
        if anomalie:
            v += random.choice((-1, 1)) * AMPLITUDE_ANOMALIE * a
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
                event_time = time.time_ns() // 1_000_000  # temps ÉVÉNEMENTIEL (ms)
                mesure = {
                    "capteur_id": capteur.capteur_id,
                    "type": type_mesure,
                    "valeur": capteur.mesurer(type_mesure, event_time / 1000, anomalie),
                    "event_time": event_time,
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
