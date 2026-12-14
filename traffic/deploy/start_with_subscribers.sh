#!/usr/bin/env bash
# First launch on a fresh VPS: import the supplied subscriber export before polling Telegram.
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${PROJECT_DIR}"
ENV_FILE="${ENV_FILE:-${PROJECT_DIR}/.env}"
IMPORT_DIR="${IMPORT_DIR:-${PROJECT_DIR}/subscriber-import}"
EXPECTED_TOTAL=1686196
export BOT_ENV_FILE="${ENV_FILE}"

[[ -d "${IMPORT_DIR}" ]] || { echo "Subscriber export directory missing: ${IMPORT_DIR}" >&2; exit 1; }
python3 scripts/preflight_production.py --env-file "${ENV_FILE}" --check-compose
docker info >/dev/null

compose=(docker compose --env-file "${ENV_FILE}")
"${compose[@]}" build bot
"${compose[@]}" up -d --wait --wait-timeout 120 postgres

# Mount the archives only in these one-off containers; they are not copied into the bot image.
"${compose[@]}" run --rm --no-deps --user "$(id -u):$(id -g)" \
  -v "${IMPORT_DIR}:/import:ro" bot \
  python scripts/import_subscriber_export.py --source-dir /import \
  --expected-total "${EXPECTED_TOTAL}" --validate-only

# The import initializes the schema. Stop the bot before it writes to PostgreSQL.
"${compose[@]}" stop bot
"${compose[@]}" run --rm --no-deps --user "$(id -u):$(id -g)" \
  -v "${IMPORT_DIR}:/import:ro" bot \
  python scripts/import_subscriber_export.py --source-dir /import \
  --expected-total "${EXPECTED_TOTAL}"

"${compose[@]}" up -d --wait --wait-timeout 180 bot
"${compose[@]}" exec -T bot python scripts/healthcheck.py
"${compose[@]}" ps
