# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

ARG RUST_IMAGE=rust:1.89.0-slim-bookworm@sha256:d7fc7de78bb8c1469933aeecbf801314d30d7d6e9f0578bba4cfa285bfa37fe6
ARG RUNTIME_IMAGE=debian:bookworm-20261123-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

FROM ${RUST_IMAGE} AS builder
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY contracts ./contracts
RUN cargo build --locked --release -p marketplace-service

FROM ${RUNTIME_IMAGE}
LABEL org.opencontainers.image.title="Pubky Market Service" \
      org.opencontainers.image.description="Server-authoritative marketplace order, inventory, payment, and connector service" \
      org.opencontainers.image.source="https://github.com/pubky/pubky-marketplace-service"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 curl && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10003 market \
    && useradd --system --uid 10003 --gid market --no-create-home market
COPY --from=builder /build/target/release/marketplace-service /usr/local/bin/marketplace-service
# The store connector worker runs from the same image with its own command:
# `connector-worker` (needs CONNECTORS_ENABLED=true).
COPY --from=builder /build/target/release/connector-worker /usr/local/bin/connector-worker
# Operator release of a wrong-identity store claim, run with the service and
# worker stopped: `store-binding-admin release --confirm <pubky-or-first-8>`.
COPY --from=builder /build/target/release/store-binding-admin /usr/local/bin/store-binding-admin
# The commit is a runtime env, set after the compile stage so a new SHA does
# not invalidate the cargo build cache. `/health` reports it as `commit`.
ARG GIT_COMMIT=unknown
ENV GIT_COMMIT=${GIT_COMMIT}
# A platform that injects PORT is bridged to BIND_ADDR, which the service reads, at startup.
ENV RUST_LOG=info
EXPOSE 8080
USER market:market
CMD ["sh", "-c", "BIND_ADDR=0.0.0.0:${PORT:-8080} exec marketplace-service"]
