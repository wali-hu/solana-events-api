# syntax=docker/dockerfile:1
# ---- build ----
FROM rust:1.96.0-slim-bookworm AS build
WORKDIR /app
# cache dependencies: build once with a stub crate
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs \
    && cargo build --release --locked --bin solana-events-api \
    && rm -rf src target/release/deps/solana_events_api* target/release/solana-events-api*
COPY migrations ./migrations
COPY src ./src
RUN touch src/main.rs src/lib.rs
RUN cargo build --release --locked --bin solana-events-api

# ---- runtime ----
# distroless: glibc + CA certificates, no shell, runs as uid 65532 (nonroot)
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /app/target/release/solana-events-api /usr/local/bin/solana-events-api
ENV BIND_ADDR=0.0.0.0:8080
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/solana-events-api"]
