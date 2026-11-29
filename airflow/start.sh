#!/usr/bin/env bash
# Démarrage d'Airflow dans un seul conteneur : scheduler + webserver.
# Si l'un des deux processus s'arrête, le conteneur s'arrête et Docker le
# relance (restart: unless-stopped).
set -euo pipefail

echo "[airflow] Migration de la base de métadonnées..."
airflow db migrate

echo "[airflow] Création de l'utilisateur ${AIRFLOW_ADMIN_USER:-admin} (si absent)..."
airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
  --firstname Admin --lastname IoT --role Admin \
  --email admin@example.org >/dev/null 2>&1 || true

mkdir -p /opt/airflow/logs /opt/airflow/data-lake

airflow scheduler &
airflow webserver --port 8080 &

wait -n
echo "[airflow] Un processus s'est arrêté, arrêt du conteneur." >&2
exit 1
