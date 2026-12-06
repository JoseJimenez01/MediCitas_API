#!/usr/bin/env bash
# End-to-end del pipeline OLAP: OLTP -> extracción -> DAG -> warehouse -> Superset.
# ADVERTENCIA: crea/modifica citas y lotes en el stack; usar en entorno de prueba.
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ ! -f .env ]]; then
  echo "Falta .env: ejecuta cp .env.example .env" >&2
  exit 1
fi
set -a
. ./.env
set +a

API_URL="${API_URL:-http://localhost:8080}"
KC_URL="${KC_URL:-http://localhost:8081/realms/medicitas/protocol/openid-connect/token}"
LOGICAL_DATE="$(date -u +%Y-%m-%dT%H:%M:%S)"
HISTORICO="e2e-historico-$(date -u +%Y%m%dT%H%M%SZ)"
INCREMENTAL="e2e-incremental-$(date -u +%Y%m%dT%H%M%SZ)"

echo "=== 1. Arrancar stack ==="
docker compose up -d --build --wait

echo "=== 2. Carga histórica ==="
docker compose --profile olap run --rm olap-extractor --mode initial --batch-id "$HISTORICO"
docker compose exec -T airflow airflow dags test medicitas_olap "$LOGICAL_DATE" \
  --conf "{\"batch_id\":\"$HISTORICO\",\"periodo_desde\":\"2026-01-01\",\"periodo_hasta\":\"2027-01-01\"}"

echo "=== 3. Cambio en el OLTP ==="
TOKEN="$(curl -sf -X POST "$KC_URL" \
  -d grant_type=password -d client_id=medicitas-api \
  -d username=recepcion1 -d password="${MED_TEST_PASSWORD}" \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')"
FECHA="$(python3 -c 'import datetime; d=datetime.date.today()+datetime.timedelta(days=21); print((d+datetime.timedelta(days=(7-d.weekday())%7)).isoformat())')"
curl -sf -X POST "$API_URL/api/citas" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d "{\"pacienteId\":1,\"profesionalId\":1,\"servicioId\":1,\"inicio\":\"${FECHA}T08:00:00-06:00\"}" \
  | python3 -m json.tool | head -n 8

echo "=== 4. Carga incremental ==="
docker compose --profile olap run --rm olap-extractor --mode incremental --batch-id "$INCREMENTAL"
docker compose exec -T airflow airflow dags test medicitas_olap "$LOGICAL_DATE" \
  --conf "{\"batch_id\":\"$INCREMENTAL\",\"periodo_desde\":\"2026-01-01\",\"periodo_hasta\":\"2027-01-01\"}"

echo "=== 5. Verificación ==="
docker compose exec -T spark-thrift-server /opt/spark/bin/beeline \
  -u jdbc:hive2://localhost:10000/medicitas_olap -n hive \
  -e "SELECT COUNT(*) AS citas FROM v_citas; SELECT * FROM v_ultima_carga;"
echo "--- métricas de ejecución ---"
tail -n 2 analytics/metrics/dag_runs.jsonl
echo "--- Superset ---"
curl -sf http://localhost:8088/health && echo

echo "E2E OLAP completado: $HISTORICO -> $INCREMENTAL"
