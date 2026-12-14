#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="${PROJECT_DIR:-/opt/admin-bot}"
ENV_FILE="${ENV_FILE:-${PROJECT_DIR}/.env}"
BACKUP_DIR="${BACKUP_DIR:-${PROJECT_DIR}/backups}"
BACKUP_RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-14}"

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "Environment file not found: ${ENV_FILE}" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a
export BOT_ENV_FILE="${ENV_FILE}"

if [[ ! "${BACKUP_RETENTION_DAYS}" =~ ^[0-9]+$ ]] || (( BACKUP_RETENTION_DAYS < 1 )); then
  echo "BACKUP_RETENTION_DAYS must be a positive number" >&2
  exit 1
fi

: "${POSTGRES_USER:?POSTGRES_USER is required}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"
: "${POSTGRES_DB:?POSTGRES_DB is required}"

mkdir -p "${BACKUP_DIR}"
chmod 700 "${BACKUP_DIR}"
umask 077

exec 9>"${BACKUP_DIR}/.backup.lock"
flock -n 9 || { echo "Another backup is already running" >&2; exit 1; }

timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
final_path="${BACKUP_DIR}/admin_bot_${timestamp}.dump"
temp_path="${final_path}.partial"
trap 'rm -f -- "${temp_path}"' EXIT

cd "${PROJECT_DIR}"
docker compose --env-file "${ENV_FILE}" exec -T \
  -e PGPASSWORD="${POSTGRES_PASSWORD}" postgres \
  pg_dump -h 127.0.0.1 -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" \
  --format=custom --compress=6 --no-owner --no-acl >"${temp_path}"

docker compose --env-file "${ENV_FILE}" exec -T postgres \
  pg_restore --list <"${temp_path}" >/dev/null

# The list command reads only the archive catalog. Force pg_restore to read and
# decompress every data block before accepting the dump as verified.
docker compose --env-file "${ENV_FILE}" exec -T postgres \
  pg_restore --file=/dev/null <"${temp_path}"

mv -- "${temp_path}" "${final_path}"
# Store only the dump basename in the checksum file. An absolute VPS path
# makes an otherwise valid off-site copy impossible to verify after download.
(
  cd "${BACKUP_DIR}"
  sha256sum "$(basename "${final_path}")" >"$(basename "${final_path}.sha256")"
)

if [[ -n "${RCLONE_REMOTE:-}" ]]; then
  rclone copyto "${final_path}" "${RCLONE_REMOTE%/}/$(basename "${final_path}")"
  rclone copyto "${final_path}.sha256" "${RCLONE_REMOTE%/}/$(basename "${final_path}.sha256")"
else
  echo "WARNING: RCLONE_REMOTE is empty; this backup remains on the same VPS" >&2
fi

find "${BACKUP_DIR}" -maxdepth 1 -type f \
  \( -name 'admin_bot_*.dump' -o -name 'admin_bot_*.dump.sha256' \) \
  -mtime "+${BACKUP_RETENTION_DAYS}" -delete

echo "Backup verified: ${final_path}"
