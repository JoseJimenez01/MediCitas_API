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
python /opt/medicitas/superset/bootstrap_superset.py

exec "$@"
