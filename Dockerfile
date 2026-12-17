FROM rust:1.94.1-bookworm AS builder
WORKDIR /code
COPY . .
ARG CARGO_BUILD_JOBS=4
# Empty for the paper image. The live service in compose.yaml sets FEATURES=exchange.
ARG FEATURES=""
# The commit, shown by status and the full check. live.sh update passes it in.
ARG BUILD_COMMIT=""
# One build at a time in the shared cache, so that the paper and the live image never
# pick up each other's binary.
RUN --mount=type=cache,id=predict-rust-target,target=/code/target,sharing=locked \
    set -eu; \
    if test -e .build-cache/rust/config.toml; then \
      mkdir -p .cargo; cp .build-cache/rust/config.toml .cargo/config.toml; \
      cargo build --locked --offline --release --features "$FEATURES"; \
    else \
      cargo build --locked --release --features "$FEATURES"; \
    fi; \
    install -m 755 target/release/predict-cluster /usr/local/bin/predict-cluster

FROM builder AS tests
RUN if [ ! -f .cargo/config.toml ]; then cargo fetch --locked; fi
RUN --network=none --mount=type=cache,id=predict-rust-target,target=/code/target cargo test --release --locked --offline --all-features

FROM debian:bookworm-slim
WORKDIR /app
COPY --from=builder /usr/local/bin/predict-cluster /usr/local/bin/
COPY config.json markets.json watchlist.json simulation.json ./
COPY fixtures/ ./fixtures/
RUN mkdir -p /data && chown 1000:1000 /data && chmod -R a+rX /app
USER 1000:1000
ENV DATA_DIR=/data MODE=paper FEED=offline TELEGRAM_SEND=no
ENTRYPOINT ["predict-cluster"]
CMD ["run"]
