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

exec "$@"
