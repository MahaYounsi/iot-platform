"""
DAG iot_consolidation_quotidienne : consolidation batch quotidienne des mesures IoT.

Planifié chaque jour à 02:00 UTC, il traite la journée J-1 :

    extract >> quality_check >> consolidate >> export_parquet

Bornes de la journée : calculées à partir de la logical date Airflow (jamais
datetime.now()). Avec schedule="0 2 * * *", le run exécuté le 29/11 à 02:00 a
pour logical date le 28/11 02:00 (début de son intervalle de données) : il
consolide donc la journée calendaire du 28/11, [28/11 00:00, 29/11 00:00[ UTC.
C'est ce qui rend le DAG rejouable : un backfill du 25/11 retraite exactement
la journée du 25/11, quel que soit le jour où on le lance.

Idempotence de bout en bout :
  - extract        : fichier de staging du jour écrasé (écriture atomique) ;
  - consolidate    : upsert sur (date, capteur_id, type) + purge des couples
                     disparus, contenu déterministe (aucun horodatage d'exécution) ;
  - export_parquet : un seul fichier par jour, remplacé atomiquement.
"""

from __future__ import annotations

import logging
import os
import shutil
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
MONGO_DB = os.getenv("MONGO_DB", "iot")
DATA_LAKE = os.getenv("DATA_LAKE_DIR", "/opt/airflow/data-lake")
ALERTES_LOG = os.getenv("AIRFLOW_ALERTES_LOG", "/opt/airflow/logs/alertes_airflow.log")

VOLUME_MIN = int(os.getenv("QUALITE_VOLUME_MIN", "1000"))  # mesures / jour
TAUX_DLQ_MAX = float(os.getenv("QUALITE_TAUX_DLQ_MAX", "0.02"))  # 2 %
# Bornes physiques (identiques au producteur et au job Spark)
BORNES = {
    "temperature": (-40.0, 125.0),
    "humidite": (0.0, 100.0),
    "vibration": (0.0, 1000.0),
}


# --------------------------------------------------------------------------
# Utilitaires
# --------------------------------------------------------------------------
def mongo():
    from pymongo import MongoClient

    return MongoClient(MONGO_URL, tz_aware=True, serverSelectionTimeoutMS=10_000)[MONGO_DB]


def journee(context):
    """Journée traitée = date de la logical date ; bornes [jour 00:00, jour+1 00:00[ UTC."""
    debut = pendulum.parse(context["ds"], tz="UTC")  # ds = logical date au format YYYY-MM-DD
    return context["ds"], debut, debut.add(days=1)


def chemin_staging(jour):
    return f"{DATA_LAKE}/_staging/date={jour}/mesures.parquet"


def ecriture_atomique(table, chemin):
    """Écrit dans un fichier temporaire puis renomme : jamais de fichier à moitié écrit."""
    import pyarrow.parquet as pq

    os.makedirs(os.path.dirname(chemin), exist_ok=True)
    tmp = chemin + ".tmp"
    pq.write_table(table, tmp)
    os.replace(tmp, chemin)


def alerte_echec(context):
    """on_failure_callback : appelé après l'échec DÉFINITIF d'une tâche (retries épuisés)."""
    ti = context["task_instance"]
    # Airflow 2.9 : hors exécution, try_number vaut « prochain essai » ;
    # prev_attempted_tries donne le nombre d'essais réellement effectués.
    essais = getattr(ti, "prev_attempted_tries", None) or ti.try_number
    ligne = (
        f"{pendulum.now('UTC').to_iso8601_string()} | ECHEC DEFINITIF"
        f" | dag={ti.dag_id} | tache={ti.task_id} | journee={context['ds']}"
        f" | run={context['run_id']} | tentatives={essais}/{ti.max_tries + 1}"
        f" | erreur={str(context.get('exception')).replace(chr(10), ' ')}\n"
    )
    os.makedirs(os.path.dirname(ALERTES_LOG), exist_ok=True)
    with open(ALERTES_LOG, "a", encoding="utf-8") as f:
        f.write(ligne)
    log.error("Alerte écrite dans %s : %s", ALERTES_LOG, ligne.strip())


# --------------------------------------------------------------------------
# Tâches
# --------------------------------------------------------------------------
def extract(**context):
    """Extrait les mesures brutes de J-1 de MongoDB vers un fichier Parquet de staging."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    jour, debut, fin = journee(context)
    log.info("Extraction des mesures du %s : [%s, %s[", jour, debut, fin)

    schema = pa.schema([
        ("capteur_id", pa.string()),
        ("type", pa.string()),
        ("valeur", pa.float64()),
        ("event_time", pa.timestamp("ms", tz="UTC")),
    ])
    chemin = chemin_staging(jour)
    os.makedirs(os.path.dirname(chemin), exist_ok=True)
    tmp = chemin + ".tmp"

    curseur = (mongo().mesures
               .find({"event_time": {"$gte": debut, "$lt": fin}},
                     {"_id": 0, "capteur_id": 1, "type": 1, "valeur": 1, "event_time": 1})
               .batch_size(50_000))
    total, lot = 0, []
    with pq.ParquetWriter(tmp, schema) as writer:  # écriture par lots : mémoire bornée
        for doc in curseur:
            lot.append(doc)
            if len(lot) == 100_000:
                writer.write_table(pa.Table.from_pylist(lot, schema=schema))
                total += len(lot)
                lot = []
        if lot:
            writer.write_table(pa.Table.from_pylist(lot, schema=schema))
            total += len(lot)

    if total == 0:
        os.remove(tmp)
        raise ValueError(f"Aucune mesure trouvée pour la journée du {jour} : rien à consolider.")
    os.replace(tmp, chemin)
    log.info("%d mesures extraites vers %s", total, chemin)
    return {"journee": jour, "nb_mesures": total, "staging": chemin}


def quality_check(**context):
    """Contrôles qualité bloquants : volume minimal, bornes physiques, taux de DLQ."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    jour, debut, fin = journee(context)
    table = pq.read_table(chemin_staging(jour), columns=["type", "valeur"])
    nb = table.num_rows

    erreurs = []
    if nb < VOLUME_MIN:
        erreurs.append(f"volume insuffisant : {nb} mesures (minimum attendu : {VOLUME_MIN})")

    hors_bornes = {}
    for type_mesure, (bas, haut) in BORNES.items():
        valeurs = table.filter(pc.equal(table["type"], type_mesure))["valeur"]
        n = pc.sum(pc.or_(pc.less(valeurs, bas), pc.greater(valeurs, haut))).as_py() or 0
        if n:
            hors_bornes[type_mesure] = n
    types_inconnus = table.filter(
        pc.invert(pc.is_in(table["type"], value_set=pa.array(list(BORNES))))).num_rows
    if hors_bornes:
        erreurs.append(f"valeurs hors bornes physiques : {hors_bornes}")
    if types_inconnus:
        erreurs.append(f"{types_inconnus} mesures de type inconnu")

    nb_dlq = mongo().dlq.count_documents({"recu_le": {"$gte": debut, "$lt": fin}})
    taux_dlq = nb_dlq / (nb + nb_dlq) if (nb + nb_dlq) else 0.0
    if taux_dlq >= TAUX_DLQ_MAX:
        erreurs.append(f"taux de messages en DLQ trop élevé : {taux_dlq:.2%} "
                       f"({nb_dlq} rejets / {nb + nb_dlq} messages, seuil {TAUX_DLQ_MAX:.0%})")

    bilan = {"journee": jour, "nb_mesures": nb, "nb_dlq": nb_dlq, "taux_dlq": round(taux_dlq, 6),
             "hors_bornes": hors_bornes}
    log.info("Bilan qualité : %s", bilan)
    if erreurs:
        # Échec BLOQUANT : AirflowFailException ne déclenche pas de retry (rejouer
        # dans 30 s ne corrigerait pas les données) mais déclenche l'alerte.
        raise AirflowFailException(
            f"Contrôle qualité KO pour le {jour} : " + " ; ".join(erreurs))
    return bilan


def consolidate(**context):
    """Statistiques journalières par (capteur_id, type), écrites par upsert (idempotent)."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from pymongo import UpdateOne

    jour, debut, fin = journee(context)
    table = pq.read_table(chemin_staging(jour), columns=["capteur_id", "type", "valeur"])
    stats = table.group_by(["capteur_id", "type"]).aggregate([
        ("valeur", "mean"),
        ("valeur", "min"),
        ("valeur", "max"),
        ("valeur", "stddev", pc.VarianceOptions(ddof=1)),  # écart-type échantillon (= Spark)
        ("valeur", "count"),
    ]).to_pylist()

    db = mongo()
    alertes = {
        (a["_id"]["capteur_id"], a["_id"]["type"]): a["n"]
        for a in db.alertes.aggregate([
            {"$match": {"debut": {"$gte": debut, "$lt": fin}}},
            {"$group": {"_id": {"capteur_id": "$capteur_id", "type": "$type"}, "n": {"$sum": 1}}},
        ])
    }

    arrondi = lambda x: None if x is None else round(x, 6)  # noqa: E731  contenu déterministe
    ops, cles = [], []
    for s in stats:
        cle = {"date": jour, "capteur_id": s["capteur_id"], "type": s["type"]}
        cles.append({"capteur_id": s["capteur_id"], "type": s["type"]})
        ops.append(UpdateOne(cle, {"$set": {
            "moyenne": arrondi(s["valeur_mean"]),
            "minimum": s["valeur_min"],
            "maximum": s["valeur_max"],
            "ecart_type": arrondi(s["valeur_stddev"]),
            "nb_mesures": s["valeur_count"],
            "nb_alertes": alertes.get((s["capteur_id"], s["type"]), 0),
            "debut_journee": debut,
            "fin_journee": fin,
        }}, upsert=True))

    coll = db.consolidations_quotidiennes
    res = coll.bulk_write(ops, ordered=False)
    # Un couple qui aurait disparu depuis un précédent passage est supprimé :
    # le contenu du jour reflète exactement la dernière exécution.
    purge = coll.delete_many({"date": jour, "$nor": cles})
    log.info("Consolidation du %s : %d couples (%d insérés, %d modifiés, %d purgés)",
             jour, len(ops), res.upserted_count, res.modified_count, purge.deleted_count)
    return {"journee": jour, "nb_couples": len(ops)}


def export_parquet(**context):
    """Exporte la consolidation du jour en un fichier Parquet unique, partitionné par date."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    jour, _, _ = journee(context)
    docs = list(mongo().consolidations_quotidiennes
                .find({"date": jour}, {"_id": 0, "debut_journee": 0, "fin_journee": 0})
                .sort([("capteur_id", 1), ("type", 1)]))
    if not docs:
        raise ValueError(f"Aucune consolidation en base pour le {jour}")

    dossier = f"{DATA_LAKE}/consolidations/date={jour}"
    fichier = f"{dossier}/consolidation_{jour.replace('-', '')}.parquet"  # horodaté par la journée
    colonnes = ["date", "capteur_id", "type", "moyenne", "minimum", "maximum",
                "ecart_type", "nb_mesures", "nb_alertes"]  # ordre fixe
    ecriture_atomique(pa.Table.from_pylist(docs).select(colonnes), fichier)

    # Un seul fichier Parquet par jour : on retire tout autre fichier du dossier.
    for nom in os.listdir(dossier):
        if os.path.join(dossier, nom) != fichier:
            os.remove(os.path.join(dossier, nom))

    relu = pq.read_table(fichier).num_rows
    if relu != len(docs):
        raise IOError(f"Relecture incohérente de {fichier} : {relu} lignes au lieu de {len(docs)}")
    shutil.rmtree(os.path.dirname(chemin_staging(jour)), ignore_errors=True)
    log.info("Export : %s (%d lignes)", fichier, relu)
    return fichier


# --------------------------------------------------------------------------
# DAG
# --------------------------------------------------------------------------
default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,  # 30 s, puis ~60 s...
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": alerte_echec,
}

with DAG(
    dag_id="iot_consolidation_quotidienne",
    description="Consolidation quotidienne des mesures IoT (J-1) : extraction, qualité, stats, Parquet",
    schedule="0 2 * * *",  # chaque jour à 02:00 UTC
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    # catchup=False : au déploiement, Airflow ne lance pas automatiquement
    # tous les jours depuis start_date. Le rattrapage d'une période passée se
    # fait explicitement avec `airflow dags backfill` (ignore ce paramètre).
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,  # actif dès le déploiement : planifié à 02:00
    default_args=default_args,
    tags=["iot", "batch"],
    doc_md=__doc__,
) as dag:
    t_extract = PythonOperator(task_id="extract", python_callable=extract)
    t_quality = PythonOperator(task_id="quality_check", python_callable=quality_check)
    t_consolidate = PythonOperator(task_id="consolidate", python_callable=consolidate)
    t_export = PythonOperator(task_id="export_parquet", python_callable=export_parquet)

    t_extract >> t_quality >> t_consolidate >> t_export
