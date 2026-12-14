#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
. ./scripts/cloud-env.sh
python3 check_fixtures.py
if [ ! -x "$CARGO_HOME/bin/rustup" ]; then
  test "$(uname -sm)" = "Linux x86_64"
  tmp="$(mktemp -d)"
  (
    cd "$tmp"
    curl --proto '=https' --tlsv1.2 -fsSL https://static.rust-lang.org/rustup/archive/1.29.3/x86_64-unknown-linux-gnu/rustup-init -o rustup-init
    printf '%s  rustup-init\n' 'b1c8cb14e30889e7e2999e6b69e62d9e9b9ffc0f4df8180564d306d9680e6c55' | sha256sum -c -
    chmod u+x rustup-init
    ./rustup-init -y --no-modify-path --profile minimal --default-toolchain 1.94.1 --component clippy --component rustfmt
  )
fi
rustc --version
cargo fetch --locked
cargo build --release --locked --offline
