"""
Génère un historique de mesures pour des journées PASSÉES, directement dans
MongoDB, afin de pouvoir démontrer le backfill Airflow.

Pourquoi pas via Kafka ? Le streaming travaille en temps réel : des événements
vieux de plusieurs jours seraient (à juste titre) écartés par le watermark
d'une minute. Les mesures brutes sont donc écrites directement dans la
collection `mesures`, au même format que celles écrites par Spark.

Le script est idempotent (index unique sur capteur_id, type, event_time et _id
déterministes pour la DLQ et les alertes) : le relancer ne crée aucun doublon.

Exemples :
  # 3 journées avant aujourd'hui (UTC)
  docker compose --profile tests run --rm service-tests python seed_historique.py
  # une journée précise, avec 5 % de messages en DLQ (contrôle qualité KO)
  docker compose --profile tests run --rm service-tests \
      python seed_historique.py --date 2026-11-20 --taux-dlq 0.05
"""

import argparse
import math
import os
import random
from datetime import date, datetime, timedelta, timezone

from pymongo import MongoClient
from pymongo.errors import BulkWriteError

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/iot")
MONGO_DB = os.getenv("MONGO_DB", "iot")

# Même modèle que le producteur (bases déterministes par couple)
TYPES = {
    "temperature": {"base_min": 18.0, "base_max": 26.0, "bruit": 0.5},
    "humidite": {"base_min": 35.0, "base_max": 60.0, "bruit": 2.0},
    "vibration": {"base_min": 40.0, "base_max": 60.0, "bruit": 3.0},
}
RAISONS_DLQ = [
    ("JSON invalide", '{"capteur_id": "capteur-3", "type": "temp'),
    ("champ manquant : valeur", '{"capteur_id": "capteur-5", "type": "humidite", "event_time": 0}'),
    ("valeur non numérique", '{"capteur_id": "capteur-2", "type": "vibration", "valeur": "N/A"}'),
]


def inserer(collection, docs):
    """insert_many non ordonné ; les documents déjà présents (11000) sont ignorés."""
    nouveaux = 0
    for i in range(0, len(docs), 20_000):
        lot = docs[i:i + 20_000]
        try:
            nouveaux += len(collection.insert_many(lot, ordered=False).inserted_ids)
        except BulkWriteError as exc:
            erreurs = exc.details["writeErrors"]
            if any(e["code"] != 11000 for e in erreurs):
                raise
            nouveaux += exc.details["nInserted"]
    return nouveaux


def generer_journee(db, jour, nb_capteurs, pas_s, taux_dlq, nb_anomalies):
    rnd = random.Random(jour.isoformat())  # reproductible
    debut = datetime(jour.year, jour.month, jour.day, tzinfo=timezone.utc)
    capteurs = [f"capteur-{i}" for i in range(1, nb_capteurs + 1)]
    couples = [(c, t) for c in capteurs for t in TYPES]
    bases = {(c, t): random.Random(f"{c}/{t}").uniform(TYPES[t]["base_min"], TYPES[t]["base_max"])
             for c, t in couples}

    # Anomalies : quelques pics par jour, chacun avec une alerte (résolue)
    pics = {}
    for _ in range(nb_anomalies):
        couple = rnd.choice(couples)
        k = rnd.randrange(10, 86_400 // pas_s - 10)
        pics[(couple, k)] = rnd.uniform(6, 10) * rnd.choice((-1, 1))

    mesures, alertes = [], []
    for (c, t) in couples:
        a = TYPES[t]["bruit"]
        for k in range(86_400 // pas_s):
            event_time = debut + timedelta(seconds=k * pas_s)
            ecart = pics.get(((c, t), k))
            valeur = bases[(c, t)] + (ecart * a if ecart else a * math.sin(rnd.uniform(0, 2 * math.pi)))
            valeur = round(max(0.0, valeur), 2)
            mesures.append({"capteur_id": c, "type": t, "event_time": event_time,
                            "valeur": valeur, "source": "seed"})
            if ecart:
                alertes.append({
                    "_id": f"seed-{jour}-{c}-{t}-{k}",
                    "capteur_id": c, "type": t, "statut": "resolue",
                    "debut": event_time, "derniere_detection": event_time,
                    "resolue_le": event_time + timedelta(seconds=40),
                    "nb_anomalies": 1,
                    "anomalies": [{"event_time": event_time, "valeur": valeur,
                                   "moyenne_ref": round(bases[(c, t)], 4)}],
                    "source": "seed",
                })

    nb_dlq = round(taux_dlq * len(mesures) / (1 - taux_dlq)) if taux_dlq else 0
    dlq = []
    for i in range(nb_dlq):
        raison, brut = RAISONS_DLQ[i % len(RAISONS_DLQ)]
        dlq.append({"_id": f"seed-{jour}-{i}", "message_brut": brut, "raison": raison,
                    "recu_le": debut + timedelta(seconds=rnd.randrange(86_400)), "source": "seed"})

    n_m = inserer(db.mesures, mesures)
    n_a = inserer(db.alertes, alertes) if alertes else 0
    n_d = inserer(db.dlq, dlq) if dlq else 0
    print(f"{jour} : {len(mesures)} mesures ({n_m} nouvelles), {len(alertes)} alertes ({n_a} nouvelles), "
          f"{len(dlq)} rejets DLQ ({n_d} nouveaux) -> taux DLQ {taux_dlq:.1%}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--jours", type=int, default=3,
                        help="nombre de journées à générer avant aujourd'hui (défaut 3)")
    parser.add_argument("--date", action="append", type=date.fromisoformat,
                        help="journée précise YYYY-MM-DD (répétable ; remplace --jours)")
    parser.add_argument("--capteurs", type=int, default=10)
    parser.add_argument("--pas", type=int, default=30, help="secondes entre deux mesures d'un couple (défaut 30)")
    parser.add_argument("--taux-dlq", type=float, default=0.003, help="part de messages rejetés (défaut 0.3 %%)")
    parser.add_argument("--anomalies", type=int, default=12, help="anomalies par journée (défaut 12)")
    args = parser.parse_args()

    aujourd_hui = datetime.now(timezone.utc).date()
    jours = args.date or [aujourd_hui - timedelta(days=i) for i in range(args.jours, 0, -1)]
    db = MongoClient(MONGO_URL, tz_aware=True)[MONGO_DB]
    print(f"Génération de l'historique dans {MONGO_URL} ({MONGO_DB}) :")
    for jour in jours:
        generer_journee(db, jour, args.capteurs, args.pas, args.taux_dlq, args.anomalies)


if __name__ == "__main__":
    main()
