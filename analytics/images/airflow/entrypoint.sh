#!/usr/bin/env bash
set -e

# Airflow 3 usa SimpleAuthManager: las passwords se leen de este archivo.
# Lo escribimos desde el .env para no dejar credenciales hardcodeadas.
printf '{"%s":"%s"}' "$AIRFLOW_ADMIN_USER" "$AIRFLOW_ADMIN_PASSWORD" \
  > "$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated"

exec airflow standalone
