"""
Empreinte (MD5) du contenu de consolidations_quotidiennes, jour par jour.

Sert à prouver l'idempotence du DAG Airflow : lancer ce script après chaque
backfill ; les empreintes doivent être identiques d'un passage à l'autre.
(Les fichiers Parquet sont dans le volume d'Airflow : voir le README pour
la commande `find` qui les liste.)

Utilisation (PowerShell comme bash, aucun guillemet à échapper) :
  docker compose --profile tests run --rm service-tests python empreinte_consolidations.py
  docker compose --profile tests run --rm service-tests python empreinte_consolidations.py 2026-11-26 2026-11-27
Sans date : les 3 journées qui précèdent aujourd'hui (UTC).
"""

import hashlib
import json
import os
import sys
from datetime import datetime, timedelta, timezone

from pymongo import MongoClient

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/iot")
MONGO_DB = os.getenv("MONGO_DB", "iot")


def main():
    jours = sys.argv[1:]
    if not jours:
        aujourd_hui = datetime.now(timezone.utc).date()
        jours = [(aujourd_hui - timedelta(days=i)).isoformat() for i in range(3, 0, -1)]

    coll = MongoClient(MONGO_URL, tz_aware=True)[MONGO_DB].consolidations_quotidiennes
    print(f"{'journée':<12} {'documents':>9}  empreinte MD5 du contenu")
    for jour in jours:
        docs = list(coll.find({"date": jour}, {"_id": 0}).sort([("capteur_id", 1), ("type", 1)]))
        contenu = json.dumps(docs, sort_keys=True, default=str).encode()
        print(f"{jour:<12} {len(docs):>9}  {hashlib.md5(contenu).hexdigest() if docs else '(aucune consolidation)'}")


if __name__ == "__main__":
    main()
