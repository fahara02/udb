# syntax=docker/dockerfile:1.7
#
# UDB broker image. Builds the `udb` binary from the ROOT crate
# (Cargo.toml + src/ live at the repo root; there is no src/udb/ crate) and runs
# it as the gRPC broker. `build.rs` vendors protoc via `protoc-bin-vendored`, and
# the google/api annotation protos are checked in under third_party/googleapis.

FROM rust:1.91-bookworm AS builder

WORKDIR /workspace

RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get update -o Acquire::Check-Valid-Until=false -o Acquire::Retries=5 \
    && apt-get install -y --no-install-recommends build-essential cmake clang curl perl nasm ninja-build pkg-config libcurl4-openssl-dev ca-certificates protobuf-compiler libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*

# Manifests and workspace members first (better layer caching). The workspace
# declares crates/udb-portable as a member, so its manifest must be present.
COPY Cargo.toml Cargo.lock build.rs ./
# The upgrade CLI embeds the release notes with include_str! at compile time.
COPY CHANGELOG.md ./
COPY crates ./crates
COPY src ./src
COPY proto ./proto
COPY third_party ./third_party
COPY configs ./configs
# Rust compile-time includes currently read docs/abac_seed.json.
COPY docs ./docs
# build.rs embeds sdk-templates/ at compile time via include_dir!, so a from-source
# --bin build fails ("sdk-templates is not a directory") without it.
COPY sdk-templates ./sdk-templates
# `udb gen calls` embeds call-templates/ with include_str!.
COPY call-templates ./call-templates
# `[[bench]] core_bench` resolves to benches/core_bench.rs; cargo needs the file
# to exist when it parses the manifest, even for a --bin build.
COPY benches ./benches
# `[[example]] dhat_hotpath` is also declared in the root manifest, so Cargo
# needs examples/ present while parsing, even for this --bin release build.
COPY examples ./examples

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/workspace/target \
    cargo build --release --bin udb --features oidc,webauthn,webrtc \
    && cp target/release/udb /tmp/udb

ARG GRPC_HEALTH_PROBE_VERSION=v0.4.37
RUN curl -fsSL \
    "https://github.com/grpc-ecosystem/grpc-health-probe/releases/download/${GRPC_HEALTH_PROBE_VERSION}/grpc_health_probe-linux-amd64" \
    -o /usr/local/bin/grpc_health_probe \
    && chmod +x /usr/local/bin/grpc_health_probe

FROM debian:bookworm-slim AS runtime

RUN groupadd --system udb \
    && useradd --system --gid udb --home-dir /app --shell /usr/sbin/nologin udb \
    && mkdir -p /var/lib/udb/db_ops /var/lib/udb/audit /var/lib/udb/run \
    && chown -R udb:udb /var/lib/udb

WORKDIR /app
COPY --from=builder /tmp/udb /usr/local/bin/udb
COPY --from=builder /usr/local/bin/grpc_health_probe /usr/local/bin/grpc_health_probe
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
# UDB-owned proto + vendored imports + default configs. Application schemas
# (e.g. the acme_billing example) are mounted in at runtime and served via an
# overridden CMD.
COPY proto ./proto
COPY third_party ./third_party
COPY configs ./configs

# db_ops (migration bootstrap/delta artifacts) must be writable by the runtime
# user: discovery from WORKDIR /app would otherwise resolve to the root-owned
# /db_ops and fail at write_bootstrap_artifacts after a migrate.
# The native control plane (:50061) and WebRTC peer listener (:50071) bind
# loopback by default; set UDB_AUTH_GRPC_ADDR=0.0.0.0:50061 and/or
# UDB_WEBRTC_GRPC_ADDR=0.0.0.0:50071 to publish them from the container.
# Audit file sink and Unix sockets: use /var/lib/udb/audit and /var/lib/udb/run.
ENV RUST_LOG=info \
    UDB_METRICS_ADDR=0.0.0.0:50052 \
    UDB_DB_OPS_ROOT=/var/lib/udb/db_ops

EXPOSE 50051 50052 50061 50071
USER udb:udb

HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 \
    CMD ["/usr/local/bin/grpc_health_probe", "-addr=127.0.0.1:50051"]

ENTRYPOINT ["/usr/local/bin/udb"]
CMD ["serve", "/app/proto", "", "0.0.0.0:50051"]
