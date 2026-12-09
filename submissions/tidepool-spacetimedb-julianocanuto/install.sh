#!/usr/bin/env bash
# Submission contract: runs once as root on a clean Ubuntu 24.04 box to install
# Rust (with wasm32-unknown-unknown target) and SpacetimeDB CLI 2.17.0.
#
# build.sh and run.sh run later as a normal user, in a fresh shell: place all
# binaries/wrappers in /usr/local/bin and do not rely on ~/.bashrc or profile.d.
set -euo pipefail

SPACETIMEDB_VERSION="2.17.0"
STDB_ROOT="/usr/local/spacetime"

# 1. Ensure base build tools are present on a clean Ubuntu 24.04 image.
if ! command -v cc >/dev/null 2>&1 || ! command -v pkg-config >/dev/null 2>&1 || ! command -v curl >/dev/null 2>&1; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  apt-get install -y -qq --no-install-recommends \
    curl ca-certificates build-essential pkg-config
fi

# 2. Install Rust toolchain if missing, accessible to all users via /usr/local/bin.
if ! command -v cargo >/dev/null 2>&1; then
  export RUSTUP_HOME=/usr/local/rustup
  export CARGO_HOME=/usr/local/cargo
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
    | sh -s -- -y --no-modify-path --profile minimal --default-toolchain stable
  chmod -R a+rX /usr/local/rustup /usr/local/cargo
  # Wrappers (not symlinks) so rustup proxies always find RUSTUP_HOME while
  # each user's CARGO_HOME stays in their own writable ~/.cargo.
  for t in cargo rustc rustup; do
    printf '#!/bin/sh\nexport RUSTUP_HOME=/usr/local/rustup\nexec /usr/local/cargo/bin/%s "$@"\n' "$t" \
      > "/usr/local/bin/$t"
    chmod 755 "/usr/local/bin/$t"
  done
fi

# 3. Ensure the wasm32-unknown-unknown target is installed for the SpacetimeDB module.
if ! rustup target list --installed | grep -qx 'wasm32-unknown-unknown'; then
  rustup target add wasm32-unknown-unknown
  [ -d /usr/local/rustup ] && chmod -R a+rX /usr/local/rustup
fi

# 4. Install SpacetimeDB CLI 2.17.0 into /usr/local/spacetime with a wrapper in /usr/local/bin.
if [ ! -x "${STDB_ROOT}/bin/${SPACETIMEDB_VERSION}/spacetimedb-cli" ]; then
  curl -sSf https://install.spacetimedb.com \
    | sh -s -- --yes --root-dir "${STDB_ROOT}"
  if [ ! -x "${STDB_ROOT}/bin/${SPACETIMEDB_VERSION}/spacetimedb-cli" ]; then
    "${STDB_ROOT}/spacetime" --root-dir="${STDB_ROOT}" version install "${SPACETIMEDB_VERSION}"
    "${STDB_ROOT}/spacetime" --root-dir="${STDB_ROOT}" version use "${SPACETIMEDB_VERSION}"
  fi
fi
chmod -R a+rX "${STDB_ROOT}"

# Invoke the pinned spacetimedb-cli binary directly so non-root users never try
# to write config files into root-owned /usr/local/spacetime while still resolving
# the co-located spacetimedb-standalone binary from the same version directory.
cat > /usr/local/bin/spacetime <<EOF
#!/bin/sh
exec ${STDB_ROOT}/bin/${SPACETIMEDB_VERSION}/spacetimedb-cli "\$@"
EOF
chmod 755 /usr/local/bin/spacetime

# 5. Sanity-check installed toolchain.
rustc --version
cargo --version
rustup target list --installed | grep -qx 'wasm32-unknown-unknown'
spacetime --version
