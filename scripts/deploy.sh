#!/usr/bin/env sh
set -eu

SERVICE_NAME="${PREFECT_DEPLOY_SERVICE:-prefect-worker}"

echo "Aguardando serviços e aplicando deploy dos flows e Automation no Prefect..."
if [ -n "${OPENWEATHERMAP_API_KEY:-}" ]; then
  docker compose exec -T --index 1 -e OPENWEATHERMAP_API_KEY="${OPENWEATHERMAP_API_KEY}" "${SERVICE_NAME}" \
    python /opt/prefect/app/scripts/deploy.py
else
  docker compose exec -T --index 1 "${SERVICE_NAME}" \
    python /opt/prefect/app/scripts/deploy.py
fi
