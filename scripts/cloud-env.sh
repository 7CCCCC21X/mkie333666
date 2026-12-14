# Source from the Codex Cloud shell. Rust stays outside the repository.
export CARGO_HOME="${CLOUD_RUST_ROOT:-/workspace/.cache}/predict-cargo"
export RUSTUP_HOME="${CLOUD_RUST_ROOT:-/workspace/.cache}/predict-rustup"
export PATH="$CARGO_HOME/bin:$PATH"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
