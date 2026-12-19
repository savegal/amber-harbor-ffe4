#!/bin/bash
# Only for a new Debian / Ubuntu VPS. Does not start Proxima or import any bot data.
set -euo pipefail
fail() { printf 'STOP: %s\n' "$*" >&2; exit 1; }
trap 'echo "STOP: setup incomplete, line $LINENO. Keep the local bot running." >&2' ERR
[[ $(id -u) == 0 ]] || fail "Run as root."
[[ -f /etc/os-release ]] || fail "Cannot identify Linux distribution."
. /etc/os-release
printf 'System: %s\n' "${PRETTY_NAME:-unknown}"
case "${ID:-}:${VERSION_ID:-}" in
    ubuntu:22.04|ubuntu:24.04|ubuntu:26.04|ubuntu:26.10|debian:12|debian:13) ;;
    *) fail "Unsupported by this installer. Run: cat /etc/os-release" ;;
esac
suite="${UBUNTU_CODENAME:-${VERSION_CODENAME:-}}"
[[ "$suite" =~ ^[a-z]+$ ]] || fail "Unknown distribution codename."
[[ -d /run/systemd/system ]] || fail "A VPS with systemd is required."
arch="$(dpkg --print-architecture)"
case "$arch" in
    amd64|arm64) ;;
    *) fail "Check Docker images and Python packages for $arch." ;;
esac
if [[ -f /root/.env && ! -L /root/.env ]]; then chmod 600 /root/.env; fi
export DEBIAN_FRONTEND=noninteractive
if command -v docker >/dev/null && docker compose version >/dev/null 2>&1; then
    echo "Using installed Docker."
    if ! command -v python3 >/dev/null; then
        apt-get update
        apt-get -y --no-remove install python3
    fi
else
    for pkg in docker.io docker-compose docker-compose-v2 docker-doc docker-buildx podman-docker containerd runc; do
        if [[ "$(dpkg-query -W -f='${Status}' "$pkg" 2>/dev/null || true)" == "install ok installed" ]]; then
            fail "Conflicting package $pkg. No packages removed."
        fi
    done
    apt-get update
    apt-get -y --no-remove install ca-certificates curl python3
    tmp="$(mktemp -d)"
    trap 'rm -f -- "$tmp/repo" "$tmp/key"; rmdir -- "$tmp"' EXIT
    base="https://download.docker.com/linux/$ID"
    curl --proto '=https' -fsSL --retry 3 "$base/gpg" -o "$tmp/key"
    grep -q '^-----BEGIN PGP PUBLIC KEY BLOCK-----' "$tmp/key" || fail "Docker repository key unavailable."
    cat > "$tmp/repo" <<EOF
Types: deb
URIs: $base
Suites: $suite
Components: stable
Architectures: $arch
Signed-By: /etc/apt/keyrings/docker.asc
EOF
    if [[ -e /etc/apt/sources.list.d/docker.sources ]]; then
        cmp -s "$tmp/repo" /etc/apt/sources.list.d/docker.sources || fail "Existing Docker repository needs review."
    fi
    if [[ -e /etc/apt/keyrings/docker.asc ]]; then
        cmp -s "$tmp/key" /etc/apt/keyrings/docker.asc || fail "Different Docker signing key already present."
    fi
    [[ ! -e /etc/apt/sources.list.d/docker.list ]] || fail "Existing Docker repository found."
    install -d -m 0755 /etc/apt/keyrings
    install -m 0644 "$tmp/key" /etc/apt/keyrings/docker.asc
    install -m 0644 "$tmp/repo" /etc/apt/sources.list.d/docker.sources
    apt-get update
    apt-get -y --no-remove install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
systemctl enable --now docker
docker info --format 'Docker {{.ServerVersion}}'
docker compose version
python3 --version
df -h /root
for img in postgres:17-bookworm python:3.12-slim python:3.12-slim-bookworm; do
    docker pull "$img"
done
printf '\nSERVER OK - Docker, Compose, Python and base images ready. No bots started.\n'
