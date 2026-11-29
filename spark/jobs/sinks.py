"""
Écritures MongoDB du job de streaming (exécutées dans les workers Python de Spark).

Ce module est importé par référence (il est sur le PYTHONPATH) et non sérialisé
avec les fonctions : le cache de connexions MongoDB reste donc vivant d'un
micro-batch à l'autre dans chaque worker.

Toutes les écritures sont IDEMPOTENTES : rejouer un micro-batch (reprise après
crash, at-least-once côté Kafka) produit exactement le même état en base.
  - mesures   : upsert sur (capteur_id, type, event_time)       -> doublons neutralisés
  - dlq       : _id = topic-partition-offset du message Kafka    -> un rejet = un document
  - agregats  : upsert sur (capteur_id, type, fenetre_debut)     -> index unique
  - alertes   : upsert sur l'alerte active du couple + garde sur event_time
"""

import logging
import math
import os
import time
from collections import defaultdict
from datetime import datetime, timezone

from pymongo import MongoClient, UpdateOne
from pymongo.errors import (
    AutoReconnect,
    BulkWriteError,
    ConnectionFailure,
    DuplicateKeyError,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
MONGO_DB = os.getenv("MONGO_DB", "iot")

WINDOW_MS = 30_000  # fenêtre de 30 s
SLIDE_MS = 10_000  # pas de 10 s
MIN_OBS = 5  # pas de détection si la fenêtre de référence a < 5 observations
SEUIL_SIGMA = 2.0  # |v - moyenne| > 2 x écart-type

logging.basicConfig(level=logging.INFO, format="%(asctime)s [spark] %(levelname)s %(message)s")
logging.getLogger("py4j").setLevel(logging.WARNING)  # pas de trace des appels JVM <-> Python
log = logging.getLogger("sinks")

_clients = {}  # un MongoClient par processus (MongoClient n'est pas fork-safe)


def get_db():
    pid = os.getpid()
    client = _clients.get(pid)
    if client is None:
        client = MongoClient(
            MONGO_URL,
            tz_aware=True,
            serverSelectionTimeoutMS=10_000,
            retryWrites=True,  # pymongo rejoue une fois une écriture sur erreur réseau
        )
        _clients[pid] = client
    return client[MONGO_DB]


def avec_retry(fn, description, tentatives=6):
    """
    Stratégie de reconnexion MongoDB en cours de vie du service : backoff
    exponentiel (1, 2, 4, 8, 16 s). Si MongoDB reste indisponible, l'exception
    remonte, le micro-batch échoue, le job s'arrête, Docker le redémarre
    (restart: unless-stopped) et Spark rejoue le batch depuis le checkpoint.
    Grâce à l'idempotence, ce rejeu ne crée aucun doublon.
    """
    delai = 1
    for essai in range(1, tentatives + 1):
        try:
            return fn()
        except (AutoReconnect, ConnectionFailure, NetworkTimeout, ServerSelectionTimeoutError) as exc:
            if essai == tentatives:
                raise
            log.warning("%s : MongoDB indisponible (%s), essai %d/%d dans %ss",
                        description, exc, essai, tentatives, delai)
            time.sleep(delai)
            delai = min(delai * 2, 30)


def ms_vers_date(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def date_vers_ms(d):
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def _bulk_idempotent(collection, ops, description):
    """bulk_write non ordonné ; les conflits d'index unique (11000) sont attendus et ignorés."""
    if not ops:
        return 0

    def ecrire():
        try:
            collection.bulk_write(ops, ordered=False)
            return 0
        except BulkWriteError as exc:
            autres = [e for e in exc.details.get("writeErrors", []) if e.get("code") != 11000]
            if autres:
                raise
            return len(exc.details.get("writeErrors", []))

    return avec_retry(ecrire, description)


# ==========================================================================
#  Requête 1 : mesures brutes + DLQ + détection d'anomalies
# ==========================================================================
def traiter_partition_mesures(rows):
    rows = list(rows)
    if not rows:
        return
    db = get_db()
    maintenant = datetime.now(timezone.utc)

    dlq_ops, mesure_ops, valides = [], [], {}
    for r in rows:
        if r.raison:
            # --- Dead letter queue : message brut + raison + horodatage ---
            dlq_ops.append(UpdateOne(
                {"_id": f"{r.topic}-{r.partition}-{r.offset}"},
                {"$setOnInsert": {
                    "message_brut": r.brut,
                    "cle": r.cle,
                    "raison": r.raison,
                    "recu_le": maintenant,
                    "kafka": {
                        "topic": r.topic,
                        "partition": r.partition,
                        "offset": r.offset,
                        "timestamp": ms_vers_date(r.kafka_ts_ms) if r.kafka_ts_ms else None,
                    },
                }},
                upsert=True,
            ))
            continue

        # --- Mesure valide : upsert sur la clé métier (doublons neutralisés) ---
        cle = (r.capteur_id, r.type, r.event_ms)
        if cle in valides:  # doublon strict dans le même micro-batch
            continue
        event_time = ms_vers_date(r.event_ms)
        valides[cle] = {"capteur_id": r.capteur_id, "type": r.type, "valeur": r.valeur,
                        "ms": r.event_ms, "event_time": event_time}
        mesure_ops.append(UpdateOne(
            {"capteur_id": r.capteur_id, "type": r.type, "event_time": event_time},
            {"$setOnInsert": {
                "valeur": r.valeur,
                "ingere_le": maintenant,
                "kafka": {"partition": r.partition, "offset": r.offset},
            }},
            upsert=True,
        ))

    _bulk_idempotent(db.dlq, dlq_ops, "dlq")
    _bulk_idempotent(db.mesures, mesure_ops, "mesures")
    if dlq_ops:
        log.info("%d message(s) rejeté(s) vers la DLQ", len(dlq_ops))

    # Les mesures du batch sont écrites AVANT la détection : la fenêtre de
    # référence (lue dans mesures) contient donc bien tout ce qui est arrivé.
    if valides:
        avec_retry(lambda: detecter_anomalies(db, list(valides.values())), "alertes")


def _stats_reference(db, capteur_id, type_mesure, debut_ms, fin_ms):
    """
    Compteurs (n, somme, somme des carrés) par tranche de 10 s sur [debut, fin[.
    Une fenêtre de 30 s = 3 tranches consécutives : on recombine en Python, ce
    qui évite une requête par valeur testée.
    """
    pipeline = [
        {"$match": {"capteur_id": capteur_id, "type": type_mesure,
                    "event_time": {"$gte": ms_vers_date(debut_ms), "$lt": ms_vers_date(fin_ms)}}},
        {"$group": {
            "_id": {"$toLong": {"$dateTrunc": {"date": "$event_time", "unit": "second", "binSize": 10}}},
            "n": {"$sum": 1},
            "s": {"$sum": "$valeur"},
            "s2": {"$sum": {"$multiply": ["$valeur", "$valeur"]}},
        }},
    ]
    return {d["_id"]: (d["n"], d["s"], d["s2"]) for d in db.mesures.aggregate(pipeline)}


def detecter_anomalies(db, valides):
    """
    Spécification 3.2 :
      - référence = fenêtre PRÉCÉDENTE COMPLÈTE de 30 s, qui ne contient pas la
        valeur testée : pour une valeur à t, c'est [floor10(t) - 30 s, floor10(t)[ ;
      - pas de détection si la référence contient < 5 observations ;
      - pas d'alerte si l'écart-type de référence vaut 0 (signal constant) ;
      - alerte « active », passée à « resolue » dès qu'une fenêtre complète
        ne contient plus aucune valeur hors seuil pour le couple.
    """
    par_couple = defaultdict(list)
    for m in valides:
        par_couple[(m["capteur_id"], m["type"])].append(m)

    for (capteur_id, type_mesure), mesures in par_couple.items():
        mesures.sort(key=lambda m: m["ms"])
        debuts_ref = [m["ms"] - m["ms"] % SLIDE_MS - WINDOW_MS for m in mesures]
        tranches = _stats_reference(db, capteur_id, type_mesure,
                                    min(debuts_ref), max(debuts_ref) + WINDOW_MS)

        for m, debut_ref in zip(mesures, debuts_ref):
            n = s = s2 = 0
            for k in range(WINDOW_MS // SLIDE_MS):
                tn, ts, ts2 = tranches.get(debut_ref + k * SLIDE_MS, (0, 0.0, 0.0))
                n, s, s2 = n + tn, s + ts, s2 + ts2
            if n < MIN_OBS:
                continue
            moyenne = s / n
            variance = max((s2 - s * s / n) / (n - 1), 0.0)  # écart-type échantillon (= stddev Spark)
            ecart_type = math.sqrt(variance)
            if ecart_type < 1e-9:
                continue  # signal constant : aucune alerte
            if abs(m["valeur"] - moyenne) > SEUIL_SIGMA * ecart_type:
                _enregistrer_anomalie(db, m, moyenne, ecart_type, n, debut_ref)

        _resoudre_alerte(db, capteur_id, type_mesure, mesures[-1]["ms"])


def _enregistrer_anomalie(db, m, moyenne, ecart_type, n, debut_ref):
    filtre_couple = {"capteur_id": m["capteur_id"], "type": m["type"]}
    # Idempotence : cette valeur a-t-elle déjà été enregistrée (rejeu d'un batch) ?
    if db.alertes.find_one({**filtre_couple, "anomalies.event_time": m["event_time"]}, {"_id": 1}):
        return
    anomalie = {
        "event_time": m["event_time"],
        "valeur": m["valeur"],
        "moyenne_ref": round(moyenne, 4),
        "ecart_type_ref": round(ecart_type, 4),
        "seuil": round(SEUIL_SIGMA * ecart_type, 4),
        "nb_obs_ref": n,
        "fenetre_ref": {"debut": ms_vers_date(debut_ref), "fin": ms_vers_date(debut_ref + WINDOW_MS)},
    }
    for _ in range(2):  # DuplicateKey possible si deux upserts concurrents créent l'alerte
        try:
            db.alertes.update_one(
                {**filtre_couple, "statut": "active"},
                {
                    "$min": {"debut": m["event_time"]},
                    "$max": {"derniere_detection": m["event_time"]},
                    "$inc": {"nb_anomalies": 1},
                    "$push": {"anomalies": {"$each": [anomalie], "$slice": -50}},
                    "$setOnInsert": {"cree_le": datetime.now(timezone.utc)},
                },
                upsert=True,
            )
            log.info("ALERTE %s / %s : valeur %.2f hors seuil (moy %.2f, 2σ = %.2f, n = %d)",
                     m["capteur_id"], m["type"], m["valeur"], moyenne, SEUIL_SIGMA * ecart_type, n)
            return
        except DuplicateKeyError:
            continue


def _resoudre_alerte(db, capteur_id, type_mesure, max_ms):
    alerte = db.alertes.find_one({"capteur_id": capteur_id, "type": type_mesure, "statut": "active"})
    if not alerte:
        return
    derniere = date_vers_ms(alerte["derniere_detection"])
    # Première fenêtre alignée (pas de 10 s) qui commence strictement après
    # la dernière valeur hors seuil : elle ne contient donc aucune anomalie.
    debut_ok = derniere - derniere % SLIDE_MS + SLIDE_MS
    fin_ok = debut_ok + WINDOW_MS
    if max_ms >= fin_ok:  # cette fenêtre est complète (on a reçu des mesures au-delà)
        res = db.alertes.update_one(
            {"_id": alerte["_id"], "statut": "active", "derniere_detection": alerte["derniere_detection"]},
            {"$set": {
                "statut": "resolue",
                "resolue_le": ms_vers_date(fin_ok),
                "fenetre_resolution": {"debut": ms_vers_date(debut_ok), "fin": ms_vers_date(fin_ok)},
            }},
        )
        if res.modified_count:
            log.info("Alerte RÉSOLUE %s / %s (fenêtre %s -> %s sans valeur hors seuil)",
                     capteur_id, type_mesure, ms_vers_date(debut_ok), ms_vers_date(fin_ok))


# ==========================================================================
#  Requête 2 : agrégats fenêtrés (sink idempotent)
# ==========================================================================
def traiter_partition_agregats(rows):
    maintenant = datetime.now(timezone.utc)
    ops = []
    for r in rows:
        ops.append(UpdateOne(
            {
                "capteur_id": r.capteur_id,
                "type": r.type,
                "fenetre_debut": ms_vers_date(r.debut_ms),
                # Garde de monotonie : en mode update, une fenêtre ne fait que
                # grossir. On n'écrase jamais une version plus complète par une
                # version partielle (rejeu depuis un checkpoint plus ancien,
                # changement de nombre d'instances). Si le filtre ne correspond
                # pas, l'upsert tente une insertion -> conflit d'index unique
                # (11000) ignoré : la version en base est conservée.
                "nb_mesures": {"$lte": r.nb_mesures},
            },
            {"$set": {
                "fenetre_fin": ms_vers_date(r.fin_ms),
                "moyenne": r.moyenne,
                "minimum": r.minimum,
                "maximum": r.maximum,
                "ecart_type": r.ecart_type,
                "nb_mesures": r.nb_mesures,
                "maj_le": maintenant,
            }},
            upsert=True,
        ))
    _bulk_idempotent(get_db().agregats, ops, "agregats")
