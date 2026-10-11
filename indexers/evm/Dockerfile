# syntax=docker/dockerfile:1.7
# evm-indexer (Rust) — EVM block follower, one image for six chains: EVM_CHAIN=ethereum listens on
# :21043, bsc :21044, polygon :21045, base :21046, arbitrum :21047, optimism :21048
# (EVM_INDEXER_PORT overrides).
# INTERNAL ONLY. Build context = repo root:
#   docker build -f indexers/evm/Dockerfile -t indexer-hub/evm-indexer .

# ─── build ───────────────────────────────────────────────
# bookworm on purpose: the runtime is distroless/cc-debian12 (= bookworm glibc). Building on a
# newer Debian can link against glibc symbols the runtime does not have.
FROM rust:1-slim-bookworm AS build
WORKDIR /src/indexers/evm

# All TLS goes through rustls + ring: a C compiler (already in rust:slim) is the only native dep.
COPY indexers/evm/Cargo.toml indexers/evm/Cargo.lock ./
COPY indexers/evm/src ./src

# Cache mounts survive between builds (registry is shared by all Rust images, target is per
# service). The binary has to be copied out of the cache mount inside the same RUN.
RUN --mount=type=cache,id=hub-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=hub-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=hub-target-evm-indexer,target=/src/indexers/evm/target,sharing=locked \
    cargo build --release --locked \
 && cp target/release/evm-indexer /evm-indexer \
 && strip /evm-indexer

# ─── runtime ─────────────────────────────────────────────
# busybox + symlinks for the applets the hub wrapper and the healthchecks use
FROM busybox:1.37.0-musl AS applets
RUN mkdir /out && cp /bin/busybox /out/busybox \
 && for a in sh wget grep sleep rm mv cat; do ln -s busybox /out/$a; done

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /evm-indexer /evm-indexer
# distroless has no shell and no http client. Docker's HEALTHCHECK and Coolify's own check (it runs
# `sh -c "curl … || wget …"` INSIDE the container) both need them, so ship one static busybox under
# all its applets (the wrapper needs sh, wget, grep, sleep). ~1 MB, no package manager.
COPY --from=applets /out/ /bin/
# Every hub component starts through the wrapper: it applies the env overlay kept by the panel
# (mode + overrides on top of the compose env) and waits while the component is switched off.
COPY hub/with-config.sh /hub/with-config.sh
ARG SOURCE_COMMIT=unknown
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT org.opencontainers.image.source=indexer-hub/indexers/evm
USER nonroot:nonroot
# No ENV EVM_INDEXER_PORT here: it would override the per-chain default port.
EXPOSE 21043 21044 21045 21046 21047 21048
# The port the binary picks: EVM_INDEXER_PORT, else the chain's default.
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
  CMD port="${EVM_INDEXER_PORT:-}"; if [ -z "$port" ]; then case "$EVM_CHAIN" in bsc) port=21044;; polygon) port=21045;; \
      base) port=21046;; arbitrum) port=21047;; optimism) port=21048;; *) port=21043;; esac; fi; \
      wget -qO /dev/null "http://127.0.0.1:$port/health" || exit 1
ENTRYPOINT ["/bin/sh", "/hub/with-config.sh", "/evm-indexer"]
