"""
Job Spark Structured Streaming : iot.mesures -> MongoDB.

Deux requêtes de streaming lisent le topic Kafka, chacune avec son propre
checkpoint sur le volume persistant CHECKPOINT_DIR :

  1. "mesures"  : parsing + validation de chaque message.
       - messages malformés            -> collection dlq (le job ne crashe jamais)
       - mesures valides               -> collection mesures (upsert, doublons neutralisés)
       - détection d'anomalies (3.2)   -> collection alertes
  2. "agregats" : fenêtres glissantes de 30 s (pas de 10 s) en TEMPS ÉVÉNEMENTIEL,
                  par couple (capteur_id, type), watermark de 1 minute,
                  dédoublonnage des doublons stricts, sink idempotent
                  (upsert sur capteur_id, type, fenetre_debut).

Sémantique : lecture at-least-once (offsets Kafka stockés dans le checkpoint,
rejeu du dernier micro-batch après un crash) + écritures idempotentes
=> effectively-once observable dans MongoDB.
"""

import json
import logging
import os
import random
import re
import socket
import struct

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import StringType, StructField, StructType

import sinks

# --------------------------------------------------------------------------
# Configuration (voir .env.example)
# --------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")
TRIGGER = os.getenv("SPARK_TRIGGER", "5 seconds")
MAX_OFFSETS_PER_TRIGGER = os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "20000")
SPARK_REPLICAS = int(os.getenv("SPARK_REPLICAS", "1"))

WATERMARK = "1 minute"
FENETRE = "30 seconds"
PAS = "10 seconds"

CHAMPS = ["capteur_id", "type", "valeur", "event_time"]
# Bornes physiques des capteurs : une valeur hors bornes est une panne du
# capteur (et non une anomalie métier) -> DLQ. Mêmes bornes que le producteur
# et que le contrôle qualité Airflow.
BORNES = {
    "temperature": (-40.0, 125.0),
    "humidite": (0.0, 100.0),
    "vibration": (0.0, 1000.0),
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [spark] %(levelname)s %(message)s")
logging.getLogger("py4j").setLevel(logging.WARNING)
log = logging.getLogger("streaming")


# --------------------------------------------------------------------------
# Identité de l'instance (passage à l'échelle : --scale service-spark=N)
# --------------------------------------------------------------------------
def _lire_nom_dns(data, pos):
    """Lit un nom DNS (avec pointeurs de compression) ; retourne (nom, position suivante)."""
    etiquettes, suite = [], None
    while True:
        longueur = data[pos]
        if longueur == 0:
            pos += 1
            break
        if longueur & 0xC0 == 0xC0:  # pointeur de compression
            if suite is None:
                suite = pos + 2
            pos = struct.unpack(">H", data[pos:pos + 2])[0] & 0x3FFF
            continue
        etiquettes.append(data[pos + 1:pos + 1 + longueur].decode())
        pos += 1 + longueur
    return ".".join(etiquettes), (suite if suite is not None else pos)


def _ptr_dns_docker(ip, serveur="127.0.0.11"):
    """
    Requête DNS PTR envoyée directement au DNS embarqué de Docker.
    (socket.gethostbyaddr lit d'abord /etc/hosts, qui ne contient que l'ID
    du conteneur, et ne donne donc pas le nom de la réplique.)
    """
    nom = ".".join(reversed(ip.split("."))) + ".in-addr.arpa"
    requete = struct.pack(">HHHHHH", random.randint(0, 0xFFFF), 0x0100, 1, 0, 0, 0)
    requete += b"".join(bytes([len(e)]) + e.encode() for e in nom.split(".")) + b"\x00"
    requete += struct.pack(">HH", 12, 1)  # type PTR, classe IN
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(2)
        s.sendto(requete, (serveur, 53))
        data, _ = s.recvfrom(1024)
    if struct.unpack(">H", data[6:8])[0] == 0:  # aucune réponse
        return None
    _, pos = _lire_nom_dns(data, 12)  # question
    pos += 4
    _, pos = _lire_nom_dns(data, pos)  # nom de la réponse
    pos += 10  # type, classe, TTL, longueur
    return _lire_nom_dns(data, pos)[0]


def nom_instance():
    """
    Nom stable de l'instance, ex. « iot-platform-service-spark-2 », obtenu par
    résolution DNS inverse de sa propre IP auprès du DNS Docker. Il survit à
    un docker kill / restart ET à une recréation du conteneur (docker compose
    up --build), ce qui permet de retrouver le même checkpoint.
    """
    if os.getenv("SPARK_INSTANCE_ID"):
        return os.environ["SPARK_INSTANCE_ID"]
    try:
        nom = _ptr_dns_docker(socket.gethostbyname(socket.gethostname()))
        if nom:
            return nom.split(".")[0]
    except (OSError, IndexError, struct.error) as exc:
        log.warning("Résolution DNS inverse impossible (%s)", exc)
    return socket.gethostname()


def partitions_assignees(instance):
    """
    Avec SPARK_REPLICAS=N > 1, l'instance de numéro k ne lit que les partitions
    p telles que p % N == k - 1. Comme la clé Kafka est capteur_id, TOUTES les
    mesures d'un capteur sont dans une seule partition, donc traitées par une
    seule instance : ses fenêtres sont complètes et cohérentes.
    Retourne None pour « toutes les partitions ».
    """
    if SPARK_REPLICAS <= 1:
        return None
    m = re.search(r"-(\d+)$", instance)
    if not m:
        log.warning("Numéro d'instance introuvable dans '%s' : lecture de toutes les partitions", instance)
        return None
    k = int(m.group(1))
    return [p for p in range(KAFKA_PARTITIONS) if p % SPARK_REPLICAS == (k - 1) % SPARK_REPLICAS]


# --------------------------------------------------------------------------
# Suivi des micro-batchs (événements écartés par le watermark, etc.)
# --------------------------------------------------------------------------
class SuiviProgression(StreamingQueryListener):
    def onQueryStarted(self, event):
        log.info("Requête '%s' démarrée (id %s)", event.name, event.id)

    def onQueryProgress(self, event):
        p = event.progress
        if p.numInputRows == 0:
            return
        ecartes = sum(op.numRowsDroppedByWatermark for op in p.stateOperators)
        log.info("[%s] batch %d : %d message(s) lus%s", p.name, p.batchId, p.numInputRows,
                 f", {ecartes} écarté(s) par le watermark (retard > 1 min)" if ecartes else "")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        log.warning("Requête %s terminée (exception : %s)", event.id, event.exception)


# --------------------------------------------------------------------------
# Lecture et validation
# --------------------------------------------------------------------------
# Tous les champs sont lus en chaîne pour pouvoir diagnostiquer précisément
# la cause d'un rejet (champ manquant vs valeur non numérique).
SCHEMA = StructType([StructField(c, StringType()) for c in CHAMPS]
                    + [StructField("_corrupt_record", StringType())])


def lire_kafka(spark, partitions):
    lecteur = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
               .option("startingOffsets", "earliest")  # 1er démarrage seulement ; ensuite : checkpoint
               .option("failOnDataLoss", "false")
               .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER))
    if partitions is None:
        lecteur = lecteur.option("subscribe", KAFKA_TOPIC)
    else:
        lecteur = lecteur.option("assign", json.dumps({KAFKA_TOPIC: partitions}))
    return lecteur.load()


def valider(kafka_df):
    """Ajoute une colonne `raison` : null si le message est valide, sinon la cause du rejet."""
    df = kafka_df.select(
        F.col("value").cast("string").alias("brut"),
        F.col("key").cast("string").alias("cle"),
        "topic", "partition", "offset",
        F.unix_millis(F.col("timestamp")).alias("kafka_ts_ms"),
    ).withColumn("j", F.from_json("brut", SCHEMA, {"mode": "PERMISSIVE",
                                                   "columnNameOfCorruptRecord": "_corrupt_record"}))

    j = F.col("j")
    valeur = j["valeur"].cast("double")
    event_ms = j["event_time"].cast("long")

    hors_bornes = F.lit(False)
    for t, (bas, haut) in BORNES.items():
        hors_bornes = hors_bornes | ((j["type"] == t) & ((valeur < bas) | (valeur > haut)))

    manquants = F.concat_ws(", ", *[F.when(j[c].isNull(), F.lit(c)) for c in CHAMPS])

    raison = (
        F.when(F.col("brut").isNull() | (F.trim(F.col("brut")) == ""), F.lit("message vide"))
        .when(j.isNull() | j["_corrupt_record"].isNotNull(), F.lit("JSON invalide"))
        .when(manquants != "", F.concat(F.lit("champ manquant : "), manquants))
        .when(valeur.isNull() | F.isnan(valeur)
              | valeur.isin(float("inf"), float("-inf")), F.lit("valeur non numérique"))
        .when(event_ms.isNull(), F.lit("event_time invalide (entier en ms attendu)"))
        .when(event_ms > F.unix_millis(F.current_timestamp()) + 5 * 60 * 1000,
              F.lit("event_time dans le futur"))
        .when(~j["type"].isin(list(BORNES)), F.lit("type inconnu"))
        .when(hors_bornes, F.lit("valeur hors bornes physiques"))
    )

    return df.select(
        "brut", "cle", "topic", "partition", "offset", "kafka_ts_ms",
        raison.alias("raison"),
        j["capteur_id"].alias("capteur_id"),
        j["type"].alias("type"),
        valeur.alias("valeur"),
        event_ms.alias("event_ms"),
    )


# --------------------------------------------------------------------------
# Sinks (foreachBatch -> écriture distribuée par partition)
# --------------------------------------------------------------------------
def sink_mesures(batch_df, batch_id):
    batch_df.foreachPartition(sinks.traiter_partition_mesures)


def sink_agregats(batch_df, batch_id):
    (batch_df.select(
        "capteur_id", "type",
        F.unix_millis(F.col("window.start")).alias("debut_ms"),
        F.unix_millis(F.col("window.end")).alias("fin_ms"),
        "moyenne", "minimum", "maximum", "ecart_type", "nb_mesures")
     .foreachPartition(sinks.traiter_partition_agregats))


def main():
    spark = (SparkSession.builder
             .appName("iot-streaming")
             .config("spark.sql.shuffle.partitions", "6")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(SuiviProgression())

    instance = nom_instance()
    partitions = partitions_assignees(instance)
    libelle = "toutes-partitions" if partitions is None else "partitions-" + "-".join(map(str, partitions))
    racine_ckpt = f"{CHECKPOINT_DIR.rstrip('/')}/{instance}/{libelle}"
    log.info("Instance %s : %s, checkpoints dans %s",
             instance, "toutes les partitions" if partitions is None else f"partitions {partitions}",
             racine_ckpt)

    messages = valider(lire_kafka(spark, partitions))

    # ---- Requête 1 : mesures brutes, DLQ, alertes --------------------------
    q_mesures = (messages.writeStream
                 .queryName("mesures")
                 .foreachBatch(sink_mesures)
                 .option("checkpointLocation", f"{racine_ckpt}/mesures")
                 .trigger(processingTime=TRIGGER)
                 .start())

    # ---- Requête 2 : agrégats fenêtrés -------------------------------------
    valides = (messages
               .filter(F.col("raison").isNull())
               .select("capteur_id", "type", "valeur", "event_ms",
                       F.timestamp_millis("event_ms").alias("event_time")))

    agregats = (valides
                .withWatermark("event_time", WATERMARK)
                # Doublons stricts : sans ce dédoublonnage, un message publié
                # deux fois serait compté deux fois (nb_mesures, moyenne).
                # L'état est purgé grâce au watermark.
                .dropDuplicatesWithinWatermark(["capteur_id", "type", "event_ms"])
                .groupBy(
                    F.col("capteur_id"),
                    F.col("type"),
                    F.window(F.col("event_time"), FENETRE, PAS))
                .agg(
                    F.avg("valeur").alias("moyenne"),
                    F.min("valeur").alias("minimum"),
                    F.max("valeur").alias("maximum"),
                    F.stddev("valeur").alias("ecart_type"),
                    F.count("*").alias("nb_mesures")))

    q_agregats = (agregats.writeStream
                  .queryName("agregats")
                  .outputMode("update")  # fenêtres émises à chaque mise à jour, upsert idempotent
                  .foreachBatch(sink_agregats)
                  .option("checkpointLocation", f"{racine_ckpt}/agregats")
                  .trigger(processingTime=TRIGGER)
                  .start())

    log.info("Requêtes démarrées : %s, %s", q_mesures.name, q_agregats.name)
    # Si une requête échoue, le processus sort en erreur et Docker le relance
    # (restart: unless-stopped) : reprise depuis le checkpoint.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
