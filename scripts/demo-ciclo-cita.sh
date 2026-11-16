#!/usr/bin/env bash
set -euo pipefail

API_URL="${API_URL:-http://localhost:8080}"
KC_URL="${KC_URL:-http://localhost:8081/realms/restaurant/protocol/openid-connect/token}"
PASS="${MED_TEST_PASSWORD:-MediCitas123!}"

get_token() {
  local user="$1"
  curl -sf -X POST "$KC_URL" \
    -d "grant_type=password" \
    -d "client_id=restaurant-api" \
    -d "username=${user}" \
    -d "password=${PASS}" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])"
}

next_monday() {
  python3 -c "import datetime; d=datetime.date.today()+datetime.timedelta(days=14); print((d+datetime.timedelta(days=(7-d.weekday())%7)).isoformat())"
}

echo "=== 1. Health & Readiness ==="
curl -sf "${API_URL}/health" && echo
curl -sf "${API_URL}/ready" && echo

echo "=== 2. Autenticacion y permisos (RF17) ==="
echo -n "Sin token /api/pacientes -> HTTP "
curl -s -o /dev/null -w "%{http_code}\n" "${API_URL}/api/pacientes"

TOKEN_RECEP=$(get_token "recepcion1")
TOKEN_ADMIN=$(get_token "admin1")

echo -n "Recepcion consultando /api/auditoria -> HTTP "
curl -s -o /dev/null -w "%{http_code}\n" -H "Authorization: Bearer ${TOKEN_RECEP}" "${API_URL}/api/auditoria"

echo -n "Fuga clinicaId=2 con token de clinica 1 (I5) -> HTTP "
curl -s -o /dev/null -w "%{http_code}\n" -H "Authorization: Bearer ${TOKEN_RECEP}" "${API_URL}/api/pacientes?clinicaId=2"

FECHA=$(next_monday)
echo "=== 3. Disponibilidad RF7 (Miss -> Hit) para ${FECHA} ==="
curl -sf -H "Authorization: Bearer ${TOKEN_RECEP}" \
  "${API_URL}/api/disponibilidad?profesionalId=1&servicioId=1&fecha=${FECHA}" | head -c 220 && echo "..."
curl -sf -H "Authorization: Bearer ${TOKEN_RECEP}" \
  "${API_URL}/api/disponibilidad?profesionalId=1&servicioId=1&fecha=${FECHA}" | head -c 220 && echo "..."

INICIO1="${FECHA}T08:00:00-06:00"
INICIO2="${FECHA}T08:30:00-06:00"

echo "=== 4. Reserva RF9 (201) y conflicto RF9/I1 (409) ==="
CITA_JSON=$(curl -sf -X POST "${API_URL}/api/citas" \
  -H "Authorization: Bearer ${TOKEN_RECEP}" \
  -H "Content-Type: application/json" \
  -d "{\"pacienteId\":1,\"profesionalId\":1,\"servicioId\":1,\"inicio\":\"${INICIO1}\"}")
CITA_ID=$(echo "$CITA_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
echo "Cita creada id=${CITA_ID}"

echo -n "Segundo intento mismo espacio (409 esperado) -> HTTP "
curl -s -o /dev/null -w "%{http_code}\n" -X POST "${API_URL}/api/citas" \
  -H "Authorization: Bearer ${TOKEN_RECEP}" \
  -H "Content-Type: application/json" \
  -d "{\"pacienteId\":2,\"profesionalId\":1,\"servicioId\":1,\"inicio\":\"${INICIO1}\"}"

echo "=== 5. Reprogramacion RF10 y validacion de cache I8 ==="
REPROG_JSON=$(curl -sf -X POST "${API_URL}/api/citas/${CITA_ID}/reprogramar" \
  -H "Authorization: Bearer ${TOKEN_RECEP}" \
  -H "Content-Type: application/json" \
  -d "{\"profesionalId\":1,\"servicioId\":1,\"inicio\":\"${INICIO2}\"}")
NUEVA_ID=$(echo "$REPROG_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
echo "Cita reprogramada id=${NUEVA_ID}"

echo "=== 6. Cancelacion RF11 ==="
curl -sf -X POST "${API_URL}/api/citas/${NUEVA_ID}/cancelar" \
  -H "Authorization: Bearer ${TOKEN_RECEP}" \
  -H "Content-Type: application/json" \
  -d '{"motivo":"Demo completada"}' | head -c 200 && echo "..."

echo "=== 7. Auditoria RF19 (admin1) ==="
curl -sf -H "Authorization: Bearer ${TOKEN_ADMIN}" \
  "${API_URL}/api/auditoria?pacienteId=1" | head -c 220 && echo "..."

echo "Demostracion completada correctamente."
