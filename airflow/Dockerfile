FROM apache/airflow:2.9.3

# L'image s'exécute déjà avec l'utilisateur non-root « airflow » (uid 50000) :
# on ne repasse JAMAIS en root (aucune instruction USER root ici).

# Dépendances du DAG, installées avec le fichier de contraintes officiel
# d'Airflow pour ne pas casser ses propres dépendances.
COPY requirements.txt /tmp/requirements.txt
RUN PY=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")') \
 && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY}.txt"

# Data lake Parquet : créé par l'utilisateur airflow, le volume nommé monté
# ici hérite de ces droits.
RUN mkdir -p /opt/airflow/data-lake

COPY --chown=airflow:root start.sh /opt/airflow/start.sh
COPY --chown=airflow:root dags/ /opt/airflow/dags/

EXPOSE 8080

CMD ["bash", "/opt/airflow/start.sh"]
