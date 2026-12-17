#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# -ne 1 ]]; then
    echo "Usage: bash deploy/backup.sh BACKUP_DIRECTORY" >&2
    exit 2
fi
mkdir -p -- "$1"
backup_root=$(cd -- "$1" && pwd)
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
stamp=$(date -u +%Y%m%dT%H%M%SZ)
staging=$(mktemp -d "$backup_root/.proxima-hub-$stamp.XXXXXX")
destination="$backup_root/${staging##*/.}"
running=$(docker compose ps --services --status running)
restart=()
for service in traffic soft funnel_bots; do
    if grep -Fxq "$service" <<< "$running"; then
        restart+=("$service")
    fi
done

finish() {
    local result=$?
    if (( ${#restart[@]} )); then
        docker compose start "${restart[@]}" || result=1
    fi
    if (( result )); then
        echo "Backup or service restart failed. Check: $staging and $destination" >&2
    fi
    exit "$result"
}
trap finish EXIT
if (( ${#restart[@]} )); then
    docker compose stop "${restart[@]}"
fi

docker compose exec -T postgres sh -ec 'pg_dump -Fc -U "$POSTGRES_USER" "$POSTGRES_DB"' > "$staging/traffic.dump"
docker compose exec -T postgres pg_restore --list < "$staging/traffic.dump" > /dev/null
docker compose run --rm --no-deps -T --entrypoint tar soft -czf - -C /app/data . > "$staging/soft-data.tar.gz"
tar -tzf "$staging/soft-data.tar.gz" > /dev/null
(cd "$staging" && sha256sum traffic.dump soft-data.tar.gz > SHA256SUMS)
mv -- "$staging" "$destination"
echo "$destination"
