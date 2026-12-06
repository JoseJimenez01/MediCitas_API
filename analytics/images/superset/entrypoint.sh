#!/usr/bin/env bash
set -e

superset db upgrade
superset fab create-admin \
  --username admin \
  --firstname Superset \
  --lastname Admin \
  --email admin@medicitas.local \
  --password "${ADMIN_PASSWORD:?}" || true
superset init
superset import-dashboards \
  -p /opt/medicitas/superset/dashboards/tablero-superset.zip \
  -u admin
python /opt/medicitas/superset/bootstrap_superset.py

exec "$@"
