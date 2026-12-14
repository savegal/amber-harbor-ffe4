#!/usr/bin/env bash
# Run manually on the VPS; this starts the real bot with the configured token.
set -Eeuo pipefail
PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${PROJECT_DIR}"
ENV_FILE="${ENV_FILE:-${PROJECT_DIR}/.env}"
export BOT_ENV_FILE="${ENV_FILE}"

python3 scripts/preflight_production.py --env-file "${ENV_FILE}" --check-compose
docker info >/dev/null
compose=(docker compose --env-file "${ENV_FILE}")
"${compose[@]}" build bot
"${compose[@]}" up -d --wait --wait-timeout 120 postgres
# Compose replaces the old bot before the new bot migrates under its runtime lock.
"${compose[@]}" up -d --no-deps --wait --wait-timeout 180 bot
"${compose[@]}" exec -T bot python scripts/healthcheck.py
"${compose[@]}" ps
