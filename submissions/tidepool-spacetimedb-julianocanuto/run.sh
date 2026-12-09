#!/usr/bin/env bash
# Submission contract: runs as a normal user from inside the submission folder.
# Receives HOTSPOT_SEED and optional PORT (default 7000). Must accept UDP
# players on PORT..PORT+15 within 30s and stay in the foreground until killed.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
PORT="${PORT:-7000}"
STDB_PORT="${STDB_PORT:-3000}"
STDB_DB="${STDB_DB:-tidepool}"
export HOTSPOT_SEED="${HOTSPOT_SEED:-1}"

find_spacetime() {
  if command -v spacetime >/dev/null 2>&1; then
    command -v spacetime
    return 0
  fi
  for candidate in \
    /usr/local/bin/spacetime \
    "$HOME/.local/bin/spacetime" \
    "$HOME/.local/spacetime/bin/current/spacetimedb-cli" \
    "$HOME/.local/share/spacetime/bin/current/spacetimedb-cli" \
    "$HOME/.local/share/spacetime/bin/spacetime"; do
    if [ -x "$candidate" ]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  echo "run.sh: spacetime CLI not found on PATH or standard install locations" >&2
  return 1
}

SPACETIME="$(find_spacetime)"

WASM_BIN="$HERE/spacetimedb-module/target/wasm32-unknown-unknown/release/tidepool_stdb.wasm"
if [ ! -f "$WASM_BIN" ]; then
  WASM_BIN="$(find "$HERE/spacetimedb-module/target/wasm32-unknown-unknown/release" -maxdepth 1 -name '*.wasm' | head -n 1 || true)"
fi
GW_BIN="$HERE/udp-gateway/target/release/udp-gateway"

if [ ! -f "$WASM_BIN" ]; then
  echo "run.sh: missing compiled WASM module ($WASM_BIN); run build.sh first" >&2
  exit 1
fi
if [ ! -x "$GW_BIN" ]; then
  echo "run.sh: missing udp-gateway binary ($GW_BIN); run build.sh first" >&2
  exit 1
fi

# Prefer RAM-backed /dev/shm when writable and large enough (>= 256 MB);
# fall back to /tmp (e.g. inside default 64 MB Docker /dev/shm containers).
DATA_DIR="/tmp/tidepool-stdb-$$"
if [ -d /dev/shm ] && [ -w /dev/shm ]; then
  SHM_AVAIL_MB="$(df -Pm /dev/shm 2>/dev/null | awk 'NR==2 {print $4}' || echo 0)"
  if [ "${SHM_AVAIL_MB:-0}" -ge 256 ]; then
    DATA_DIR="/dev/shm/tidepool-stdb-$$"
  fi
fi
mkdir -p "$DATA_DIR"

STDB_PID=""
GW_PID=""

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [ -n "$GW_PID" ] && kill -0 "$GW_PID" 2>/dev/null; then
    kill "$GW_PID" 2>/dev/null || true
    wait "$GW_PID" 2>/dev/null || true
  fi
  if [ -n "$STDB_PID" ] && kill -0 "$STDB_PID" 2>/dev/null; then
    kill "$STDB_PID" 2>/dev/null || true
    wait "$STDB_PID" 2>/dev/null || true
  fi
  rm -rf "$DATA_DIR"
  exit "$rc"
}
trap cleanup EXIT INT TERM

# 1. Start local SpacetimeDB standalone instance.
"$SPACETIME" start \
  --listen-addr "127.0.0.1:${STDB_PORT}" \
  --data-dir "$DATA_DIR" \
  --non-interactive &
STDB_PID=$!

# 2. Wait for SpacetimeDB HTTP health endpoint.
READY=0
for _ in $(seq 1 150); do
  if ! kill -0 "$STDB_PID" 2>/dev/null; then
    echo "run.sh: SpacetimeDB exited prematurely" >&2
    exit 1
  fi
  if curl -sf "http://127.0.0.1:${STDB_PORT}/v1/ping" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 0.1
done
if [ "$READY" -ne 1 ]; then
  echo "run.sh: SpacetimeDB did not become ready on 127.0.0.1:${STDB_PORT} within 15s" >&2
  exit 1
fi

# 3. Publish the prebuilt WASM module (fast, no runtime compilation).
"$SPACETIME" publish "$STDB_DB" \
  --server "http://127.0.0.1:${STDB_PORT}" \
  --bin-path "$WASM_BIN" \
  --delete-data=always \
  --anonymous \
  --yes \
  --no-config

# 4. Launch udp-gateway in foreground (waited child so cleanup trap always fires).
export SPACETIMEDB_URI="http://127.0.0.1:${STDB_PORT}"
"$GW_BIN" \
  --port "$PORT" \
  --ports 16 \
  --terrain "$HERE/terrain.txt" \
  --stdb-uri "http://127.0.0.1:${STDB_PORT}" \
  --stdb-db "$STDB_DB" &
GW_PID=$!
wait "$GW_PID"
