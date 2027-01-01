#!/usr/bin/env bash
set -euo pipefail
umask 077

app=/root/proxima-hub
state=/var/lib/proxima-hub-update
installed=/usr/local/sbin/proxima-hub-update
project=proxima-hub
origin=https://github.com/savegal/amber-harbor-ffe4.git
branch=experiment/proxima-hub
workers=(soft traffic funnel_bots)
export GIT_TERMINAL_PROMPT=0

fail() { printf '%s\n' "$*" >&2; exit 1; }

repo() { git --git-dir="$state/repo" "$@"; }

fetch_branch() {
    repo fetch --quiet --no-tags "$origin" "refs/heads/$branch:refs/remotes/origin/deploy" || return 1
    repo rev-parse --verify 'refs/remotes/origin/deploy^{commit}'
}

compose() {
    local source=$1
    local images=$2
    shift 2
    local files=(-f "$source/compose.yaml")
    if [[ -n $images ]]; then files+=(-f "$images"); fi
    docker compose --project-name "$project" --env-file "$app/.env" "${files[@]}" "$@"
}

image_overrides() {
    local slot=$1 worker
    printf 'services:\n'
    for worker in "${workers[@]}"; do
        printf '  %s:\n    image: proxima-hub-release-%s:%s\n' "$worker" "$worker" "$slot"
    done
}

install_notices() {
    local revision=$1
    repo show "$revision:traffic/owner_alerts.py" > "$state/owner_alerts.py.new"
    python3 -I -c 'import ast,sys; ast.parse(open(sys.argv[1]).read())' "$state/owner_alerts.py.new"
    mv -f -- "$state/owner_alerts.py.new" "$state/owner_alerts.py"
    install -m 0700 -- "${BASH_SOURCE[0]}" "$installed.new"
    mv -f -- "$installed.new" "$installed"
}

upgrade_timer() {
    [[ -s $state/active && -x $installed ]] || fail 'Install the timer before upgrading it.'
    local revision=${1:-}
    [[ $revision =~ ^[0-9a-f]{40}$ ]] || fail 'Provide the full updater commit ID.'
    repo show "$revision:deploy/auto-update.sh" | cmp -s - "${BASH_SOURCE[0]}" || fail 'Updater source mismatch.'
    install_notices "$revision"
    printf 'AUTO-UPDATE NOTICES READY · %s\n' "$revision"
}

install_timer() {
    local worker container revision
    [[ ! -e $state/active ]] || fail 'Auto-update is already configured. Use systemctl to manage its timer.'
    command -v git >/dev/null || fail 'Install git first: apt-get install -y git'
    [[ -f $app/compose.yaml && -s $app/.env ]] || fail "The restored project is missing from $app."
    for worker in postgres "${workers[@]}"; do
        container=$(compose "$app" '' ps --status running -q "$worker")
        [[ -n $container ]] || fail "Start the VPS project before setup. $worker is stopped."
    done
    if [[ ! -d $state/repo ]]; then git init --bare --quiet "$state/repo"; fi
    revision=$(fetch_branch)
    for worker in "${workers[@]}"; do
        container=$(compose "$app" '' ps --status running -q "$worker")
        docker image tag "$(docker inspect --format '{{.Image}}' "$container")" "proxima-hub-release-$worker:initial"
    done
    image_overrides initial > "$state/initial.yaml"
    install_notices "$revision"
    install -m 0644 /dev/stdin /etc/systemd/system/proxima-hub-update.service <<'UNIT'
[Unit]
Description=Update Proxima Hub from GitHub
Wants=network-online.target
After=network-online.target docker.service
Requires=docker.service

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/proxima-hub-update run
TimeoutStartSec=25min
UNIT
    install -m 0644 /dev/stdin /etc/systemd/system/proxima-hub-update.timer <<'UNIT'
[Unit]
Description=Check for Proxima Hub updates

[Timer]
OnBootSec=2min
OnUnitInactiveSec=2min
AccuracySec=10s

[Install]
WantedBy=timers.target
UNIT
    printf '%s initial\n' "$revision" > "$state/active"
    systemctl daemon-reload
    systemctl enable --now proxima-hub-update.timer
    printf 'AUTO-UPDATE READY · %s · %s\n' "$branch" "$revision"
}

check_initial_sources() {
    local baseline=$1 candidate=$2
    local scratch
    scratch=$(mktemp -d "$state/baseline.XXXXXXXX")
    if ! repo archive "$baseline" compose.yaml soft traffic deploy/backup.sh | tar -x -C "$scratch"; then
        rm -rf -- "$scratch"
        return 1
    fi
    if ! python3 - "$app" "$scratch" "$candidate" <<'PY'
import sys
from pathlib import Path

app, baseline, candidate = map(Path, sys.argv[1:])
patterns = (
    'compose.yaml', 'deploy/backup.sh', 'soft/Dockerfile', 'soft/.dockerignore',
    'soft/Dockerfile.hub', 'soft/Dockerfile.hub.dockerignore', 'soft/requirements.txt', 'soft/docs/tokora-openapi.json', 'soft/proxima_bot/**/*.py',
    'traffic/Dockerfile', 'traffic/.dockerignore', 'traffic/requirements.txt',
    'traffic/*.py', 'traffic/scripts/**/*.py',
)

def contents(path):
    if path.is_file():
        return path.read_bytes().replace(b'\r\n', b'\n')
    return None

conflicts = set()
for pattern in patterns:
    for live_file in app.glob(pattern):
        relative = live_file.relative_to(app)
        live = contents(live_file)
        if live is not None and live not in (contents(baseline / relative), contents(candidate / relative)):
            conflicts.add(relative.as_posix())
if conflicts:
    sys.exit('Publish these VPS-only source changes before the first update:\n' + '\n'.join(sorted(conflicts)))
PY
    then
        rm -rf -- "$scratch"
        return 1
    fi
    rm -rf -- "$scratch"
}

check_storage() {
    local baseline=$1 baseline_images=$2 next=$3 next_images=$4
    local rendered
    rendered=$(mktemp -d "$state/config.XXXXXXXX")
    if ! compose "$baseline" "$baseline_images" config --format json > "$rendered/before.json" ||
       ! compose "$next" "$next_images" config --format json > "$rendered/after.json"; then
        rm -rf -- "$rendered"
        return 1
    fi
    local result=0
    python3 - "$rendered/before.json" "$rendered/after.json" <<'PY' || result=$?
import json
import sys

with open(sys.argv[1]) as stream:
    before = json.load(stream)
with open(sys.argv[2]) as stream:
    after = json.load(stream)

old_services = before['services']
new_services = after['services']
protected = ('DATABASE_URL', 'DATABASE_PATH', 'BOT_TOKEN', 'ADMIN_IDS', 'SOFT_OWNER_ID')
if (old_services.keys() != new_services.keys()
        or before.get('volumes') != after.get('volumes')
        or before.get('networks') != after.get('networks')
        or old_services['postgres'] != new_services['postgres']
        or any(old.get('volumes', []) != new_services[name].get('volumes', [])
               for name, old in old_services.items())
        or any(old.get('environment', {}).get(key) != new_services[name].get('environment', {}).get(key)
               for name, old in old_services.items() for key in protected)):
    sys.exit('This commit changes protected project settings. Review the configuration and deploy it manually.')
PY
    rm -rf -- "$rendered"
    return "$result"
}

# Keep Telegram credentials in the Compose pipe, away from argv, logs and shell evaluation.
notify_update() {
    if ! compose "$app" '' config --format json |
        timeout 25s python3 -I "$state/owner_alerts.py" "$1" "$target" "$((SECONDS - started))" "$stage" "$2" "$journal"; then
        printf 'Telegram update notification failed (%s)\n' "$1" >&2
    fi
}

finish_update() {
    local code=$?
    trap - EXIT
    set +e
    if [[ $marked == yes ]]; then
        compose "$app" '' exec -T traffic rm -f /app/.runtime/updating || printf 'Could not remove update marker.\n' >&2
    fi
    if (( code != 0 )); then
        # A Git outage or a stopped service can persist across many timer ticks.
        if [[ $announced == yes || ! -f $state/last-error ]] ||
           (( $(date +%s) - $(stat -c %Y "$state/last-error") >= 900 )); then
            notify_update error "$code"
            touch "$state/last-error"
        fi
    elif [[ $announced == yes ]]; then
        notify_update done 0
        rm -f -- "$state/last-error"
    fi
    cat -- "$journal" >&3
    rm -f -- "$journal"
    exit "$code"
}

monitored_update() {
    exec 3>&1
    journal=$(mktemp "$state/journal.XXXXXXXX")
    started=$SECONDS
    stage='Проверка GitHub'
    announced=no
    marked=no
    target=''
    trap finish_update EXIT
    trap 'exit 143' TERM
    trap 'exit 130' INT
    run_update > "$journal" 2>&1
}

run_update() {
    [[ -s $state/active ]] || fail 'Auto-update has not been installed.'
    local currently_running current_slot latest next_slot current_source current_images next_source
    read -r currently_running current_slot < "$state/active"
    [[ $currently_running =~ ^[0-9a-f]{40}$ ]] || fail 'Invalid active revision.'
    case $current_slot in
        initial) current_source=$app; current_images=$state/initial.yaml; next_slot=a ;;
        a) current_source=$state/a; current_images=$state/a/.release.yaml; next_slot=b ;;
        b) current_source=$state/b; current_images=$state/b/.release.yaml; next_slot=a ;;
        *) fail 'Invalid active release slot.' ;;
    esac
    latest=$(fetch_branch)
    if [[ $latest == "$currently_running" ]] || [[ -f $state/failed && $(<"$state/failed") == "$latest" ]]; then return 0; fi
    target=$latest
    stage='Проверка ветки и сервисов'
    repo merge-base --is-ancestor "$currently_running" "$latest" || fail 'The configured branch was rewritten. Manual review required.'
    local service running
    running=$(compose "$current_source" "$current_images" ps --status running --services)
    for service in postgres "${workers[@]}"; do
        grep -Fxq "$service" <<< "$running" || fail "$service is stopped. Update postponed."
    done

    started=$SECONDS
    announced=yes
    notify_update start 0
    stage='Подготовка и сборка'
    printf 'Preparing %s\n' "$latest"
    next_source=$state/$next_slot
    rm -rf -- "$next_source"
    mkdir -- "$next_source"
    repo archive "$latest" compose.yaml soft traffic deploy/backup.sh | tar -x -C "$next_source"
    image_overrides "$next_slot" > "$next_source/.release.yaml"
    if ! {
        { [[ $current_slot != initial ]] || check_initial_sources "$currently_running" "$next_source"; } &&
        check_storage "$current_source" "$current_images" "$next_source" "$next_source/.release.yaml" &&
        compose "$next_source" "$next_source/.release.yaml" build "${workers[@]}"
    }; then
        printf '%s\n' "$latest" > "$state/failed"
        fail 'Preflight or build failed. The running release was left in place.'
    fi

    stage='Резервная копия'
    # backup.sh also restarts the old workers. Both boots share traffic_runtime.
    if compose "$current_source" "$current_images" exec -T traffic touch /app/.runtime/updating; then
        marked=yes
    fi
    if ! bash "$app/deploy/backup.sh" "$state/backups"; then
        printf '%s\n' "$latest" > "$state/failed"
        fail 'Backup failed. Check the backup directory and service status before retrying.'
    fi
    stage='Запуск и проверка сервисов'
    if compose "$next_source" "$next_source/.release.yaml" up --detach --no-deps --no-build --pull never --wait --wait-timeout 180 "${workers[@]}"; then
        printf '%s %s\n' "$latest" "$next_slot" > "$state/active.new"
        mv -f -- "$state/active.new" "$state/active"
        printf 'DEPLOY OK · %s\n' "$latest"
        return 0
    fi

    printf '%s\n' "$latest" > "$state/failed"
    stage='Запуск не удался · откат'
    # A boot error may happen before Python installs its application logger.
    compose "$next_source" "$next_source/.release.yaml" logs --no-color --tail 60 "${workers[@]}" 2>&1 |
        grep -E 'ERROR|CRITICAL|FATAL|Traceback|Error:|Exception:|File ".+", line [0-9]+' | tail -24 || true
    printf 'New release failed its startup checks. Restoring the previous application images.\n' >&2
    compose "$current_source" "$current_images" up --detach --no-deps --no-build --pull never --wait --wait-timeout 180 "${workers[@]}" || fail 'Automatic application rollback failed. Check the journal and the backups.'
    stage='Запуск не удался · предыдущая версия восстановлена'
    fail 'Previous application release restored. The failed commit was blocked.'
}

[[ $EUID == 0 ]] || fail 'Run this script as root on the VPS.'
install -d -m 0700 "$state"
exec 9> "$state/lock"
flock -n 9 || fail 'Another installation or update is in progress.'
case ${1:-} in
    install) install_timer ;;
    upgrade) upgrade_timer "${2:-}" ;;
    run) monitored_update ;;
    retry) rm -f -- "$state/failed" "$state/last-error"; monitored_update ;;
    *) fail 'Usage: auto-update.sh install|upgrade COMMIT|run|retry' ;;
esac
