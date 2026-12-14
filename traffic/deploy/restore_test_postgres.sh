#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="${PROJECT_DIR:-/opt/admin-bot}"
ENV_FILE="${ENV_FILE:-${PROJECT_DIR}/.env}"
KEEP_RESTORE_DB="${KEEP_RESTORE_DB:-0}"

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 /absolute/path/to/admin_bot_TIMESTAMP.dump" >&2
  exit 2
fi

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "Environment file not found: ${ENV_FILE}" >&2
  exit 1
fi

dump_path="$1"
if [[ ! -f "${dump_path}" ]]; then
  echo "Backup dump not found: ${dump_path}" >&2
  exit 1
fi
dump_path="$(realpath -- "${dump_path}")"
checksum_path="${dump_path}.sha256"
if [[ ! -f "${checksum_path}" ]]; then
  echo "Checksum file not found: ${checksum_path}" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a
export BOT_ENV_FILE="${ENV_FILE}"

: "${POSTGRES_USER:?POSTGRES_USER is required}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"
: "${POSTGRES_DB:?POSTGRES_DB is required}"

cd "$(dirname "${dump_path}")"
sha256sum -c "$(basename "${checksum_path}")"
cd "${PROJECT_DIR}"

restore_db="admin_bot_restore_$(date -u +%Y%m%dT%H%M%SZ)_$$"
created=0
compose=(docker compose --env-file "${ENV_FILE}")

cleanup() {
  if [[ "${created}" == "1" && "${KEEP_RESTORE_DB}" != "1" ]]; then
    "${compose[@]}" exec -T \
      -e PGPASSWORD="${POSTGRES_PASSWORD}" postgres \
      dropdb -h 127.0.0.1 -U "${POSTGRES_USER}" --if-exists "${restore_db}" \
      >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

"${compose[@]}" exec -T \
  -e PGPASSWORD="${POSTGRES_PASSWORD}" postgres \
  createdb -h 127.0.0.1 -U "${POSTGRES_USER}" "${restore_db}"
created=1

"${compose[@]}" exec -T \
  -e PGPASSWORD="${POSTGRES_PASSWORD}" postgres \
  pg_restore -h 127.0.0.1 -U "${POSTGRES_USER}" -d "${restore_db}" \
  --exit-on-error --no-owner --no-acl <"${dump_path}"

table_count="$(
  "${compose[@]}" exec -T \
    -e PGPASSWORD="${POSTGRES_PASSWORD}" postgres \
    psql -h 127.0.0.1 -U "${POSTGRES_USER}" -d "${restore_db}" \
    -v ON_ERROR_STOP=1 -Atqc \
    "SELECT count(*) FROM pg_tables WHERE schemaname = 'public';"
)"
table_count="${table_count//$'\r'/}"
table_count="${table_count//$'\n'/}"
if [[ ! "${table_count}" =~ ^[0-9]+$ ]] || (( table_count < 10 )); then
  echo "Restore validation failed: only ${table_count:-0} public tables found" >&2
  exit 1
fi

missing_critical="$(
  "${compose[@]}" exec -T \
    -e PGPASSWORD="${POSTGRES_PASSWORD}" postgres \
    psql -h 127.0.0.1 -U "${POSTGRES_USER}" -d "${restore_db}" \
    -v ON_ERROR_STOP=1 -Atqc \
    "SELECT count(*) FROM (VALUES
       ('workers'), ('offers'), ('leads'), ('lead_attribution_events'),
       ('payments'), ('payment_items'), ('adjustments'), ('worker_notifications'),
       ('join_request_facts'), ('membership_events'), ('membership_states'),
       ('membership_episodes'), ('membership_coverage_gaps'),
       ('subscriber_participations'), ('subscriber_project_finals'),
       ('subscriber_project_final_lines'), ('subscriber_count_corrections')
     ) AS required(name)
     WHERE to_regclass('public.' || name) IS NULL;"
)"
missing_critical="${missing_critical//$'\r'/}"
missing_critical="${missing_critical//$'\n'/}"
if [[ "${missing_critical}" != "0" ]]; then
  echo "Restore validation failed: ${missing_critical} critical tables are missing" >&2
  exit 1
fi

echo "Restore test passed: ${table_count} public tables restored into ${restore_db}"
if [[ "${KEEP_RESTORE_DB}" == "1" ]]; then
  created=0
  echo "KEEP_RESTORE_DB=1: temporary database was kept for manual inspection"
fi
