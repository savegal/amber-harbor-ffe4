#!/usr/bin/env bash
# Reconcile an already running bot with its original subscriber files.
# This imports only account IDs/usernames/Premium, without starting polling.
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${PROJECT_DIR}"
ENV_FILE="${ENV_FILE:-${PROJECT_DIR}/.env}"
IMPORT_DIR="${IMPORT_DIR:-${PROJECT_DIR}/subscriber-import}"
EXPECTED_TOTAL="${EXPECTED_TOTAL:-1686196}"
EXPORT_PREFIX="${EXPORT_PREFIX:-join_accounts_all_jsonl_gz_20260927_200409_sprdsuaz}"
export BOT_ENV_FILE="${ENV_FILE}"

[[ -d "${IMPORT_DIR}" ]] || { echo "Нет исходных файлов в ${IMPORT_DIR}" >&2; exit 1; }
[[ -f "${ENV_FILE}" ]] || { echo "Нет рабочего .env: ${ENV_FILE}" >&2; exit 1; }
compose=(docker compose --env-file "${ENV_FILE}")

# The database must already be running. Neither the bot nor PostgreSQL is
# started/restarted here; one-off containers execute only the importer.
"${compose[@]}" exec -T postgres sh -c 'pg_isready -q -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
"${compose[@]}" build bot
import_command=("${compose[@]}" run --rm --no-deps --user "$(id -u):$(id -g)"
  -v "${IMPORT_DIR}:/import:ro" bot python scripts/import_subscriber_export.py
  --source-dir /import --expected-total "${EXPECTED_TOTAL}" --export-prefix "${EXPORT_PREFIX}")
"${import_command[@]}" --validate-only
"${import_command[@]}"
echo "Сверка завершена. Нажмите «Обновить» в разделе «Сбор заявок»."
