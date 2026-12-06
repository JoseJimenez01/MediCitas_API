#!/usr/bin/env bash
set -e

# Inicializar archivos de control compartidos (queries.lock y pipeline.lock) con lectura publica
# para que spark-thrift-server (uid 185) y superset (uid 1000) puedan verificar bloqueos desde el arranque.
CONTROL_DIR="${MEDICITAS_CONTROL:-/opt/medicitas/control}"
mkdir -p "$CONTROL_DIR"
touch "$CONTROL_DIR/pipeline.lock" "$CONTROL_DIR/queries.lock"
chmod 644 "$CONTROL_DIR/pipeline.lock" "$CONTROL_DIR/queries.lock"

# Airflow 3 usa SimpleAuthManager: las passwords se leen de este archivo.
# Lo escribimos desde el .env para no dejar credenciales hardcodeadas.
printf '{"%s":"%s"}' "$AIRFLOW_ADMIN_USER" "$AIRFLOW_ADMIN_PASSWORD" \
  > "$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated"

exec airflow standalone
