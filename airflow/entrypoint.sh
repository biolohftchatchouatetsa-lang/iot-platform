#!/usr/bin/env bash
# Démarrage d'Airflow en mode mono-conteneur : base SQLite + scheduler + webserver.
set -euo pipefail

airflow db migrate

airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
  --firstname Admin --lastname IoT --role Admin \
  --email admin@example.com 2>/dev/null || true

airflow scheduler &
exec airflow webserver --port 8080
