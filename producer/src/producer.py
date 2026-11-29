"""
Simulateur de capteurs IoT.

Toutes les INTERVAL_MS (500 ms par défaut), chaque capteur publie une mesure
pour chacun des trois types (temperature, humidite, vibration) sur le topic
Kafka iot.mesures, avec capteur_id comme clé de partitionnement.

Choix de modélisation :
- chaque couple (capteur, type) a une valeur de base propre ;
- le bruit est BORNÉ (et non gaussien). Avec un bruit gaussien, environ 4,6 %
  des valeurs dépassent naturellement 2 écarts-types : la règle d'anomalie
  |v - moyenne| > 2σ lèverait des alertes en permanence. On utilise un bruit
  a·sin(U), U uniforme sur [0, 2π[ (loi « arcsinus », oscillation de phase
  aléatoire) : il est borné par a et son écart-type vaut a/√2, donc
  2σ ≈ 1,41a, soit 41 % de marge au-dessus du bruit maximal. (Un bruit
  uniforme ne laisse que 15 % de marge, 2σ = 1,15a : les fluctuations de
  l'écart-type estimé sur 60 points suffisaient à créer des faux positifs.)
- toutes les ANOMALY_INTERVAL_S secondes, une anomalie (pic de 6 à 10 fois
  l'amplitude du bruit) est injectée sur un couple tiré au hasard, ce qui
  garantit plusieurs anomalies observables par minute (exigence 3.2).
"""

import json
import logging
import math
import os
import random
import signal
import sys
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# --------------------------------------------------------------------------
# Configuration (variables d'environnement, voir .env.example)
# --------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
NB_CAPTEURS = int(os.getenv("NB_CAPTEURS", "10"))
INTERVAL_MS = int(os.getenv("PRODUCER_INTERVAL_MS", "500"))
ANOMALY_INTERVAL_S = float(os.getenv("ANOMALY_INTERVAL_S", "20"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [producer] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# --------------------------------------------------------------------------
# Modèle physique des mesures
#   base_min/base_max : plage dans laquelle on tire la valeur de base du couple
#   bruit             : amplitude a du bruit uniforme [-a, +a]
#   bornes            : bornes physiques (jamais dépassées, même en anomalie)
# --------------------------------------------------------------------------
TYPES = {
    "temperature": {"base_min": 18.0, "base_max": 26.0, "bruit": 0.5, "bornes": (-40.0, 125.0)},
    "humidite": {"base_min": 35.0, "base_max": 60.0, "bruit": 2.0, "bornes": (0.0, 100.0)},
    "vibration": {"base_min": 40.0, "base_max": 60.0, "bruit": 3.0, "bornes": (0.0, 1000.0)},
}

running = True


def arreter(signum, _frame):
    """docker stop envoie SIGTERM : on sort proprement de la boucle."""
    global running
    log.info("Signal %s reçu, arrêt en cours...", signum)
    running = False


def creer_producteur() -> KafkaProducer:
    """
    Connexion à Kafka avec reconnexion à backoff exponentiel.

    Le healthcheck Docker garantit que Kafka est prêt AU DÉMARRAGE ; si le
    broker redevient indisponible plus tard, on retente ici indéfiniment
    (1 s, 2 s, 4 s ... plafonné à 30 s) au lieu de crasher.
    """
    delai = 1
    while running:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                acks="all",                  # attendre l'écriture effective
                retries=10,                  # renvoi auto en cas d'erreur transitoire
                linger_ms=20,                # petit regroupement des envois
                reconnect_backoff_ms=500,    # reconnexion auto en cours de vie
                reconnect_backoff_max_ms=10_000,
                max_block_ms=30_000,
            )
            log.info("Connecté à Kafka (%s)", KAFKA_BOOTSTRAP)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka indisponible, nouvelle tentative dans %ss", delai)
            time.sleep(delai)
            delai = min(delai * 2, 30)
    sys.exit(0)


def borner(valeur: float, type_mesure: str) -> float:
    bas, haut = TYPES[type_mesure]["bornes"]
    return max(bas, min(haut, valeur))


def generer_valeur(base: float, type_mesure: str) -> float:
    a = TYPES[type_mesure]["bruit"]
    bruit = a * math.sin(random.uniform(0, 2 * math.pi))  # borné par a, σ = a/√2
    return round(borner(base + bruit, type_mesure), 2)


def generer_anomalie(base: float, type_mesure: str) -> float:
    a = TYPES[type_mesure]["bruit"]
    ecart = random.uniform(6, 10) * a * random.choice((-1, 1))
    return round(borner(base + ecart, type_mesure), 2)


def on_erreur(exc: KafkaError):
    log.error("Échec d'envoi d'un message : %s", exc)


def main():
    signal.signal(signal.SIGTERM, arreter)
    signal.signal(signal.SIGINT, arreter)

    capteurs = [f"capteur-{i}" for i in range(1, NB_CAPTEURS + 1)]
    # Valeur de base fixe par couple (capteur, type), DÉTERMINISTE (graine =
    # nom du couple) : un redémarrage du producteur ne crée pas de saut de
    # niveau, qui serait légitimement détecté comme une rupture.
    bases = {
        (c, t): random.Random(f"{c}/{t}").uniform(p["base_min"], p["base_max"])
        for c in capteurs
        for t, p in TYPES.items()
    }

    producer = creer_producteur()
    periode = INTERVAL_MS / 1000
    prochain_tick = time.monotonic()
    prochaine_anomalie = time.monotonic() + ANOMALY_INTERVAL_S
    nb_envoyes = 0

    log.info(
        "Démarrage : %d capteurs x %d types toutes les %d ms vers '%s'",
        NB_CAPTEURS, len(TYPES), INTERVAL_MS, KAFKA_TOPIC,
    )

    while running:
        # Couple qui recevra une anomalie à ce tick (au plus un)
        cible_anomalie = None
        if time.monotonic() >= prochaine_anomalie:
            cible_anomalie = (random.choice(capteurs), random.choice(list(TYPES)))
            prochaine_anomalie += ANOMALY_INTERVAL_S

        for capteur_id in capteurs:
            for type_mesure in TYPES:
                base = bases[(capteur_id, type_mesure)]
                if (capteur_id, type_mesure) == cible_anomalie:
                    valeur = generer_anomalie(base, type_mesure)
                    log.info("ANOMALIE injectée : %s / %s = %s (base %.2f)",
                             capteur_id, type_mesure, valeur, base)
                else:
                    valeur = generer_valeur(base, type_mesure)

                mesure = {
                    "capteur_id": capteur_id,
                    "type": type_mesure,          # temperature | humidite | vibration
                    "valeur": valeur,
                    "event_time": time.time_ns() // 1_000_000,  # temps ÉVÉNEMENTIEL (ms)
                }
                try:
                    producer.send(
                        KAFKA_TOPIC,
                        value=json.dumps(mesure).encode(),
                        key=capteur_id.encode(),  # <- clé de partitionnement
                    ).add_errback(on_erreur)
                    nb_envoyes += 1
                except KafkaError as exc:
                    # Buffer plein / broker injoignable trop longtemps
                    log.error("Envoi impossible (%s), reconnexion...", exc)
                    producer.close(timeout=5)
                    producer = creer_producteur()

        if nb_envoyes and nb_envoyes % 1200 == 0:  # ~ toutes les 20 s
            log.info("%d messages envoyés", nb_envoyes)

        # Cadence stable : on vise des ticks réguliers, sans dérive cumulée
        prochain_tick += periode
        attente = prochain_tick - time.monotonic()
        if attente > 0:
            time.sleep(attente)
        else:
            prochain_tick = time.monotonic()

    log.info("Vidage du buffer et fermeture du producteur...")
    producer.flush(timeout=10)
    producer.close(timeout=10)


if __name__ == "__main__":
    main()
