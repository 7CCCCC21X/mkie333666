#!/bin/sh
# The build stage can use the host's Cargo registry and lockfile without contacting the network.
set -eu
cd "$(dirname "$0")"
if ! command -v cargo >/dev/null 2>&1 && [ -x /workspace/.cache/predict-cargo/bin/cargo ]; then
  . ./scripts/cloud-env.sh
fi
if command -v cargo >/dev/null 2>&1; then
  mkdir -p .build-cache/rust
  cargo fetch --locked
  cargo vendor --offline --locked --versioned-dirs .build-cache/rust/vendor > .build-cache/rust/config.toml
fi
docker compose build bot
