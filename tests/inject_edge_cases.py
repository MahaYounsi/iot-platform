"""
Injection de cas limites dans le topic iot.mesures, puis vérification du
comportement du pipeline dans MongoDB.

Chaque scénario utilise un capteur de test dédié, ce qui rend son effet
observable sans ambiguïté (ses fenêtres ne contiennent que les événements
injectés) :

  test-retard          événements en retard de 5 à 45 s     -> INTÉGRÉS aux fenêtres
  test-hors-watermark  événements en retard de 90 à 180 s   -> ÉCARTÉS par le watermark
                                                                (conservés dans `mesures`)
  test-desordre        event_time non monotone              -> rangés dans la bonne fenêtre
  test-doublon         chaque message publié deux fois      -> comptés une seule fois
  test-anomalie        base stable puis pic                 -> alerte active puis résolue
  (clé test-malforme)  JSON invalide, champ manquant,       -> DLQ avec la raison du rejet
                       valeur non numérique, etc.

Le service-producer doit tourner : c'est lui qui fait avancer le watermark.

Utilisation :
  # dans Docker (recommandé)
  docker compose --profile tests run --rm service-tests
  # depuis l'hôte
  pip install -r tests/requirements.txt
  KAFKA_BOOTSTRAP=localhost:29092 MONGO_URL=mongodb://localhost:27017/iot python tests/inject_edge_cases.py

Options : --sans-verification (injection seule), --attente N (secondes avant
vérification, défaut 75).
"""

import argparse
import json
import math
import os
import random
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/iot")
MONGO_DB = os.getenv("MONGO_DB", "iot")

FENETRE_MS, PAS_MS = 30_000, 10_000

OK, KO = "[OK]", "[ÉCHEC]"


def maintenant_ms():
    return time.time_ns() // 1_000_000


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def log(msg=""):
    print(msg, flush=True)


def mesure(capteur, type_mesure, valeur, event_ms):
    return {"capteur_id": capteur, "type": type_mesure, "valeur": valeur, "event_time": event_ms}


def fenetres_attendues(events_ms):
    """Fenêtres glissantes (30 s, pas 10 s) -> nombre d'événements attendus dans chacune."""
    compte = Counter()
    for t in events_ms:
        base = t - t % PAS_MS
        for debut in (base - 20_000, base - 10_000, base):
            compte[debut] += 1
    return compte


class Injecteur:
    def __init__(self):
        self.producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, acks="all")

    def envoyer(self, cle, valeur):
        """valeur : dict (sérialisé en JSON) ou bytes (envoyé tel quel, ex. JSON invalide)."""
        brut = valeur if isinstance(valeur, bytes) else json.dumps(valeur).encode()
        self.producer.send(KAFKA_TOPIC, key=cle.encode(), value=brut)
        return brut

    def flush(self):
        self.producer.flush(timeout=30)


# ==========================================================================
#  Scénarios
# ==========================================================================
def injecter(inj):
    t0 = maintenant_ms()
    attendu = {"t0": t0}
    log(f"=== Injection des cas limites ({datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC) ===")
    log(f"Kafka : {KAFKA_BOOTSTRAP}, topic {KAFKA_TOPIC}\n")

    # 1. Retards tolérés (<= 45 s, watermark = 1 min) -------------------------
    retards = [5, 15, 25, 35, 45]
    ev = [t0 - r * 1000 for r in retards]
    for r, t in zip(retards, ev):
        inj.envoyer("test-retard", mesure("test-retard", "temperature", 20 + r / 100, t))
        log(f"[retard]       test-retard         event_time={iso(t)} (retard {r:>3} s)")
    attendu["test-retard"] = ev

    # 2. Retards au-delà du watermark ---------------------------------------
    retards_ko = [90, 120, 180]
    ev = [t0 - r * 1000 for r in retards_ko]
    for r, t in zip(retards_ko, ev):
        inj.envoyer("test-hors-watermark", mesure("test-hors-watermark", "temperature", 21.0, t))
        log(f"[hors wm]      test-hors-watermark event_time={iso(t)} (retard {r:>3} s)")
    attendu["test-hors-watermark"] = ev

    # 3. Désordre : event_time non monotone pour un même capteur -------------
    decalages = [2, 14, 6, 22, 9, 17]
    ev = [t0 - d * 1000 for d in decalages]
    for t in ev:
        inj.envoyer("test-desordre", mesure("test-desordre", "humidite", 50.0, t))
    log(f"[désordre]     test-desordre       ordre d'envoi : {', '.join(iso(t) for t in ev)}")
    attendu["test-desordre"] = ev

    # 4. Doublons stricts : même message (mêmes octets) publié deux fois -----
    ev = [t0 - d * 1000 for d in (3, 8, 13, 18)]
    for t in ev:
        brut = inj.envoyer("test-doublon", mesure("test-doublon", "vibration", 50.0, t))
        inj.producer.send(KAFKA_TOPIC, key=b"test-doublon", value=brut)
    log(f"[doublon]      test-doublon        {len(ev)} messages distincts, publiés 2 fois chacun "
        f"({2 * len(ev)} envois)")
    attendu["test-doublon"] = ev

    # 5. Messages malformés -> DLQ --------------------------------------------
    cle = "test-malforme"
    malformes = [
        (b'{"capteur_id": "capteur-1", "type": "temperature", "valeur": 21.5, "event_time": ',
         "JSON invalide"),
        (b"ceci n'est pas du JSON", "JSON invalide"),
        (json.dumps({"capteur_id": "capteur-1", "type": "temperature", "event_time": t0}).encode(),
         "champ manquant : valeur"),
        (json.dumps({"type": "humidite", "valeur": 40.0}).encode(),
         "champ manquant : capteur_id, event_time"),
        (json.dumps(mesure("capteur-1", "temperature", "abc", t0)).encode(), "valeur non numérique"),
        (json.dumps(mesure("capteur-1", "pression", 1013.0, t0)).encode(), "type inconnu"),
        (json.dumps(mesure("capteur-1", "humidite", 150.0, t0)).encode(), "valeur hors bornes physiques"),
        (json.dumps(mesure("capteur-1", "temperature", 21.0, "hier")).encode(), "event_time invalide"),
        (json.dumps(mesure("capteur-1", "temperature", 21.0, t0 + 3_600_000)).encode(),
         "event_time dans le futur"),
    ]
    for brut, raison in malformes:
        inj.envoyer(cle, brut)
        log(f"[malformé]     attendu « {raison} » : {brut[:70].decode(errors='replace')}")
    attendu["malformes"] = [r for _, r in malformes]

    # 6. Anomalie : 30 s de base stable puis un pic ----------------------------
    rnd = random.Random(42)
    base_ev = [t0 - 40_000 + i * 1000 for i in range(30)]  # de t0-40 s à t0-11 s
    for t in base_ev:
        inj.envoyer("test-anomalie", mesure("test-anomalie", "temperature",
                                            round(20 + 0.5 * math.sin(rnd.uniform(0, 6.283)), 2), t))
    t_pic = t0 - 5_000
    inj.envoyer("test-anomalie", mesure("test-anomalie", "temperature", 30.0, t_pic))
    log(f"[anomalie]     test-anomalie       30 valeurs ~20 °C puis pic à 30 °C ({iso(t_pic)})")
    attendu["anomalie_pic"] = t_pic

    inj.flush()
    log("\nInjection terminée.")
    return attendu


def alimenter_apres_anomalie(inj, duree_s):
    """Valeurs normales en temps réel : au bout d'une fenêtre complète sans
    valeur hors seuil, l'alerte doit passer à « resolue »."""
    log(f"Envoi de valeurs normales pour test-anomalie pendant {duree_s} s (résolution de l'alerte)...")
    rnd = random.Random(7)
    fin = time.monotonic() + duree_s
    while time.monotonic() < fin:
        inj.envoyer("test-anomalie", mesure("test-anomalie", "temperature",
                                            round(20 + 0.5 * math.sin(rnd.uniform(0, 6.283)), 2),
                                            maintenant_ms()))
        inj.flush()
        time.sleep(1)


# ==========================================================================
#  Vérification dans MongoDB
# ==========================================================================
def verifier(attendu):
    from pymongo import MongoClient

    db = MongoClient(MONGO_URL, tz_aware=True)[MONGO_DB]
    t0 = attendu["t0"]
    d = lambda ms: datetime.fromtimestamp(ms / 1000, tz=timezone.utc)  # noqa: E731
    bilan = []

    def controle(ok, texte):
        bilan.append(ok)
        log(f"  {OK if ok else KO} {texte}")

    def agregats(capteur):
        return {int(a["fenetre_debut"].timestamp() * 1000): a["nb_mesures"]
                for a in db.agregats.find({"capteur_id": capteur,
                                           "fenetre_debut": {"$gte": d(t0 - 300_000)}})}

    def nb_mesures(capteur, events):
        return db.mesures.count_documents({"capteur_id": capteur,
                                           "event_time": {"$in": [d(t) for t in events]}})

    def comparer_fenetres(capteur, events):
        att, obs = fenetres_attendues(events), agregats(capteur)
        ecarts = {iso(k): (att.get(k, 0), obs.get(k, 0)) for k in set(att) | set(obs)
                  if att.get(k, 0) != obs.get(k, 0)}
        return att, obs, ecarts

    log("\n=== Vérification dans MongoDB ===")

    log("\n1. Événements en retard de 5 à 45 s (watermark 1 min) : intégrés")
    att, obs, ecarts = comparer_fenetres("test-retard", attendu["test-retard"])
    controle(not ecarts, f"{len(obs)}/{len(att)} fenêtres attendues présentes avec le bon nb_mesures"
             + (f" ; écarts (attendu, observé) : {ecarts}" if ecarts else ""))

    log("\n2. Événements en retard de 90 à 180 s : écartés par le watermark")
    ev = attendu["test-hors-watermark"]
    obs = agregats("test-hors-watermark")
    controle(not obs, f"aucune fenêtre d'agrégat créée ({len(obs)} trouvée(s))")
    n = nb_mesures("test-hors-watermark", ev)
    controle(n == len(ev), f"mais conservés dans la collection mesures ({n}/{len(ev)}) : "
             "le batch quotidien Airflow les prendra en compte")

    log("\n3. Événements désordonnés : rangés selon leur event_time")
    att, obs, ecarts = comparer_fenetres("test-desordre", attendu["test-desordre"])
    controle(not ecarts, f"{len(obs)}/{len(att)} fenêtres conformes à l'event_time (et non à l'ordre d'arrivée)"
             + (f" ; écarts : {ecarts}" if ecarts else ""))

    log("\n4. Doublons stricts : neutralisés")
    ev = attendu["test-doublon"]
    n = nb_mesures("test-doublon", ev)
    controle(n == len(ev), f"collection mesures : {n} document(s) pour {len(ev)} messages distincts "
             f"envoyés 2 fois (upsert sur capteur_id, type, event_time)")
    att, obs, ecarts = comparer_fenetres("test-doublon", ev)
    controle(not ecarts, "agrégats : nb_mesures non gonflé (dropDuplicatesWithinWatermark)"
             + (f" ; écarts : {ecarts}" if ecarts else ""))

    log("\n5. Messages malformés : dead letter queue")
    rejets = list(db.dlq.find({"cle": "test-malforme", "recu_le": {"$gte": d(t0 - 5_000)}}))
    raisons = Counter(r["raison"] for r in rejets)
    for raison, nb in Counter(attendu["malformes"]).items():
        trouve = sum(v for k, v in raisons.items() if k.startswith(raison))
        controle(trouve == nb, f"« {raison} » : {trouve}/{nb} en DLQ")
    if rejets:
        exemple = rejets[0]
        log(f"     exemple de document dlq : raison={exemple['raison']!r}, "
            f"message_brut={exemple['message_brut'][:50]!r}, recu_le={exemple['recu_le']:%H:%M:%S}, "
            f"kafka={exemple['kafka']['partition']}/{exemple['kafka']['offset']}")
    log(f"     total dlq : {db.dlq.count_documents({})} document(s)")

    log("\n6. Détection d'anomalie (référence = fenêtre précédente complète)")
    t_pic = attendu["anomalie_pic"]
    alerte = db.alertes.find_one({"capteur_id": "test-anomalie", "anomalies.event_time": d(t_pic)})
    controle(alerte is not None, "pic à 30 °C détecté : alerte créée")
    if alerte:
        a = next(x for x in alerte["anomalies"] if x["event_time"] == d(t_pic))
        log(f"     référence {a['fenetre_ref']['debut']:%H:%M:%S}-{a['fenetre_ref']['fin']:%H:%M:%S} : "
            f"moyenne {a['moyenne_ref']}, écart-type {a['ecart_type_ref']}, n = {a['nb_obs_ref']}, "
            f"|30 - {a['moyenne_ref']}| > {a['seuil']}")
        controle(alerte["statut"] == "resolue",
                 f"statut actuel : {alerte['statut']}"
                 + (f" (résolue le {alerte['resolue_le']:%H:%M:%S}, fenêtre "
                    f"{alerte['fenetre_resolution']['debut']:%H:%M:%S}-"
                    f"{alerte['fenetre_resolution']['fin']:%H:%M:%S} sans valeur hors seuil)"
                    if alerte["statut"] == "resolue" else ""))

    log(f"\n=== Bilan : {sum(bilan)}/{len(bilan)} contrôles réussis ===")
    return all(bilan)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sans-verification", action="store_true", help="injecter sans vérifier")
    parser.add_argument("--attente", type=int, default=75,
                        help="secondes avant la vérification (défaut 75)")
    args = parser.parse_args()

    inj = Injecteur()
    attendu = injecter(inj)
    if args.sans_verification:
        return 0
    # Pendant l'attente, on alimente test-anomalie pour permettre la résolution.
    alimenter_apres_anomalie(inj, max(args.attente - 15, 45))
    log("Attente de la fin du traitement Spark (15 s)...")
    time.sleep(15)
    return 0 if verifier(attendu) else 1


if __name__ == "__main__":
    sys.exit(main())
