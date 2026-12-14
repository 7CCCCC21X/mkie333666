#!/bin/sh
set -eu
cd "$(dirname "$0")"
if ! command -v cargo >/dev/null 2>&1 && [ -x /workspace/.cache/predict-cargo/bin/cargo ]; then
  . ./scripts/cloud-env.sh
fi
python3 check_fixtures.py
python3 tests/gce_deploy.py
cargo fmt --all --check
cargo clippy --locked --offline --all-targets -- -D warnings
cargo test --locked --offline
cargo build --release --locked --offline
target/release/predict-cluster replay
TELEGRAM_SEND=no target/release/predict-cluster tg-test
