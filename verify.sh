#!/bin/sh
set -eu
export MODE=paper FEED=offline TELEGRAM_SEND=no TELEGRAM_POLL=no
cd "$(dirname "$0")"
if ! command -v cargo >/dev/null 2>&1 && [ -x /workspace/.cache/predict-cargo/bin/cargo ]; then
  . ./scripts/cloud-env.sh
fi
python3 check_fixtures.py
python3 tests/gce_deploy.py
bash -n live.sh
cargo fmt --all --check
cargo clippy --locked --offline --all-targets -- -D warnings
cargo clippy --locked --offline --all-features --all-targets -- -D warnings
cargo test --locked --offline
cargo test --locked --offline --all-features
cargo build --release --locked --offline
target/release/predict-cluster replay
TELEGRAM_SEND=no target/release/predict-cluster tg-test
