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
# El dashboard referencia v_citas, que puede no existir todavía si el warehouse
# se está cargando por primera vez. No es fatal: bootstrap_superset.py reintenta
# el import hasta que el esquema medicitas_olap esté disponible.
superset import-dashboards \
  -p /opt/medicitas/superset/dashboards/tablero-superset.zip \
  -u admin || echo "[entrypoint] import del dashboard diferido a bootstrap_superset.py" >&2
# El aprovisionamiento que depende del warehouse se hace en segundo plano:
# Superset queda sirviendo /health desde el primer arranque y los roles/RLS/dashboard
# se aplican solos en cuanto la primera carga del DAG crea medicitas_olap.
python /opt/medicitas/superset/bootstrap_superset.py &

exec "$@"
