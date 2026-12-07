#!/usr/bin/env bash
# CA1 / E2-11: verifica que el warehouse y Superset sobreviven a un reinicio.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ ! -f .env ]]; then
  echo "Falta .env: ejecuta cp .env.example .env" >&2
  exit 1
fi
set -a
. ./.env
set +a

fail() { echo "FALLO: $*" >&2; exit 1; }

query_count() {
  docker compose exec -T spark-thrift-server /opt/spark/bin/beeline \
    -u jdbc:hive2://localhost:10000/medicitas_olap -n hive \
    -e "SELECT COUNT(*) FROM medicitas_olap.v_citas;" 2>/dev/null \
    | awk '/^\|/ { gsub(/ /, "", $2); print $2; exit }'
}

dashboard_count() {
  python_code=$(cat <<'PY'
from superset.app import create_app
app = create_app()
app.app_context().push()
from superset import db
from superset.models.dashboard import Dashboard
print(db.session.query(Dashboard).filter_by(slug="medicitas-olap").count())
PY
)
  printf '%s\n' "$python_code" | docker compose exec -T superset python - 2>/dev/null | tail -n 1
}

echo "=== 1. Asegurar stack y carga inicial ==="
docker compose up -d --build
docker compose up -d --wait bd auth api airflow spark-thrift-server hive-metastore superset

if ! query_count >/dev/null 2>&1; then
  echo "Warehouse vacio: ejecutando carga inicial del DAG"
  docker compose exec -T airflow airflow dags test medicitas_olap
fi

BEFORE="$(query_count)"
[[ "$BEFORE" =~ ^[0-9]+$ ]] || fail "No se pudo leer el conteo antes del reinicio"
echo "Citas antes del reinicio: $BEFORE"

echo "=== 2. Reiniciar metastore, Thrift y Superset en orden ==="
docker compose restart hive-metastore
docker compose up -d --wait hive-metastore
docker compose restart spark-thrift-server
docker compose up -d --wait spark-thrift-server
docker compose restart superset
docker compose up -d --wait superset

AFTER="$(query_count)"
[[ "$AFTER" =~ ^[0-9]+$ ]] || fail "No se pudo leer el conteo despues del reinicio"
[[ "$AFTER" == "$BEFORE" ]] || fail "El conteo cambio: $BEFORE -> $AFTER"

DASHBOARDS="0"
for _ in $(seq 1 30); do
  DASHBOARDS="$(dashboard_count || true)"
  [[ "$DASHBOARDS" == "1" ]] && break
  sleep 2
done
[[ "$DASHBOARDS" == "1" ]] || fail "El dashboard medicitas-olap no sobrevivió al reinicio"

echo "OK: $AFTER citas, tablas registradas y dashboard presente tras reiniciar (CA1)."
