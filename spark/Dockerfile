# Image Spark officielle Apache.
# NB : le dépôt apache/spark-py s'arrête à la v3.4.0 ; le sujet exige Spark 3.5+.
# On utilise donc l'image officielle apache/spark (variante python3), qui est
# la continuation d'apache/spark-py (voir ADR dans le README).
FROM apache/spark:3.5.7-java17-python3

ARG SPARK_VERSION=3.5.7
ARG SCALA_VERSION=2.12
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1

# --- Étapes de BUILD en root (téléchargement des jars, pip) -------------
# Le conteneur, lui, ne s'exécute PAS en root (USER spark plus bas).
USER root

# Connecteur Kafka et ses dépendances, intégrés à l'image : pas de
# --packages au démarrage (pas d'accès réseau ni de cache Ivy nécessaires).
RUN set -eux; \
    cd /opt/spark/jars; \
    M=https://repo1.maven.org/maven2; \
    for url in \
      "$M/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      "$M/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar" \
      "$M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "$M/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
    ; do wget -q "$url"; done; \
    chmod 644 /opt/spark/jars/*.jar

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# Dossier de checkpoint : appartient à l'utilisateur spark. Le volume nommé
# spark-checkpoints monté ici hérite de ces droits à sa création.
RUN mkdir -p /checkpoints && chown -R spark:spark /checkpoints

COPY log4j2.properties /opt/spark/conf/log4j2.properties

WORKDIR /opt/spark/work-dir
COPY --chown=spark:spark jobs/ ./jobs/

ENV PYTHONPATH=/opt/spark/work-dir/jobs \
    PYTHONUNBUFFERED=1 \
    CHECKPOINT_DIR=/checkpoints

# Utilisateur non privilégié fourni par l'image (uid 185)
USER spark

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[*]", \
     "--driver-memory", "1g", \
     "--conf", "spark.sql.shuffle.partitions=6", \
     "--conf", "spark.sql.session.timeZone=UTC", \
     "--conf", "spark.ui.showConsoleProgress=false", \
     "/opt/spark/work-dir/jobs/streaming.py"]
