#!/usr/bin/env bash
# Submission contract: build everything needed to run the server.
# Runs as a normal user from inside the submission folder (< 10-minute limit).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"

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
  echo "build.sh: spacetime CLI not found on PATH or standard install locations" >&2
  return 1
}

SPACETIME="$(find_spacetime)"

# 1. Compile the authoritative SpacetimeDB WASM module.
cargo build \
  --manifest-path "$HERE/spacetimedb-module/Cargo.toml" \
  --target wasm32-unknown-unknown \
  --release

WASM_BIN="$HERE/spacetimedb-module/target/wasm32-unknown-unknown/release/tidepool_stdb.wasm"
if [ ! -f "$WASM_BIN" ]; then
  WASM_BIN="$(find "$HERE/spacetimedb-module/target/wasm32-unknown-unknown/release" -maxdepth 1 -name '*.wasm' | head -n 1 || true)"
fi
if [ ! -f "$WASM_BIN" ]; then
  echo "build.sh: compiled WASM module not found" >&2
  exit 1
fi

# 2. Generate typed Rust client bindings from the compiled WASM module.
BINDINGS_DIR="$HERE/udp-gateway/src/module_bindings"
rm -rf "$BINDINGS_DIR"
mkdir -p "$BINDINGS_DIR"
"$SPACETIME" generate \
  --lang rust \
  --out-dir "$BINDINGS_DIR" \
  --bin-path "$WASM_BIN" \
  --yes \
  --no-config

# 3. Build the native Rust UDP gateway.
cargo build \
  --manifest-path "$HERE/udp-gateway/Cargo.toml" \
  --release
