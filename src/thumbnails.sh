#!/usr/bin/env bash
# Render every table's thumbnail. Uses a chiitiler server on CHIITILER_URL if one
# is already listening; otherwise installs chiitiler into .cache/chiitiler-<os>-<cpu>,
# starts it for this run, and stops it afterwards. Needs Node.js 24.12+.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PORT="${CHIITILER_PORT:-13579}"
export CHIITILER_URL="${CHIITILER_URL:-http://localhost:$PORT}"
# One install per OS/CPU: node_modules holds native binaries (esbuild, MapLibre),
# and this repo may be shared between a host and a container.
DIR="$ROOT/.cache/chiitiler-$(uname -s)-$(uname -m)"
LOG="$ROOT/.cache/chiitiler.log"

up() { curl -s -o /dev/null "$CHIITILER_URL/health"; }
# npx and chiitiler spawn child processes; stop the whole tree.
killtree() { for c in $(pgrep -P "$1" 2>/dev/null); do killtree "$c"; done; kill "$1" 2>/dev/null || true; }

PID=
if ! up; then
    command -v node >/dev/null || { echo "node not found: install Node.js 24.12+ for thumbnails"; exit 1; }
    node -e 'const [a,b]=process.versions.node.split(".").map(Number); process.exit(a>24||(a==24&&b>=12)?0:1)' \
        || { echo "Node.js $(node --version) is too old: chiitiler needs 24.12+"; exit 1; }
    if [ ! -d "$DIR/node_modules" ]; then
        rm -rf "$DIR"
        git clone --depth 1 https://github.com/Kanahiro/chiitiler "$DIR"
        (cd "$DIR" && npm install --silent)
    fi
    (cd "$DIR" && CHIITILER_PORT="$PORT" CHIITILER_PROCESSES=0 exec npx tsx src/main.ts) > "$LOG" 2>&1 &
    PID=$!
    trap 'killtree $PID' EXIT
    for _ in $(seq 1 60); do up && break; sleep 1; done
    up || { echo "chiitiler did not start; see $LOG"; exit 1; }
fi

cd "$ROOT"
uv run --with pyarrow --with fastavro --with shapely python -I src/build_thumbnails.py
