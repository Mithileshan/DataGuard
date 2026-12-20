#!/usr/bin/env bash
set -euo pipefail

airflow db migrate
airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:-dataguard-admin-2026}" \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com || true
