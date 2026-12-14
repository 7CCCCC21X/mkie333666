FROM rust:1.94.1-bookworm AS builder
WORKDIR /code
COPY . .
ARG CARGO_BUILD_JOBS=4
RUN --mount=type=cache,id=predict-rust-target,target=/code/target \
    set -eu; \
    if test -e .build-cache/rust/config.toml; then \
      mkdir -p .cargo; cp .build-cache/rust/config.toml .cargo/config.toml; \
      cargo build --locked --offline --release; \
    else \
      cargo build --locked --release; \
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
