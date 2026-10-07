# syntax=docker/dockerfile:1.7
# tron-indexer (Rust) — TRON block follower, tenant `appzenith`. INTERNAL ONLY (:21040).
# Build context = repo root:
#   docker build -f indexers/tron/Dockerfile -t indexer-hub/tron-indexer .

# ─── build ───────────────────────────────────────────────
# bookworm on purpose: the runtime is distroless/cc-debian12 (= bookworm glibc). Building on a
# newer Debian can link against glibc symbols the runtime does not have.
FROM rust:1-slim-bookworm AS build
WORKDIR /src/indexers/tron

# All TLS goes through rustls + ring: a C compiler (already in rust:slim) is the only native dep.
COPY indexers/tron/Cargo.toml indexers/tron/Cargo.lock ./
COPY indexers/tron/src ./src

# Cache mounts survive between builds (registry is shared by all Rust images, target is per
# service). The binary has to be copied out of the cache mount inside the same RUN.
RUN --mount=type=cache,id=hub-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=hub-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=hub-target-tron-indexer,target=/src/indexers/tron/target,sharing=locked \
    cargo build --release --locked \
 && cp target/release/tron-indexer /tron-indexer \
 && strip /tron-indexer

# ─── runtime ─────────────────────────────────────────────
# busybox + symlinks for the applets the hub wrapper and the healthchecks use
FROM busybox:1.37.0-musl AS applets
RUN mkdir /out && cp /bin/busybox /out/busybox \
 && for a in sh wget grep sleep rm mv cat; do ln -s busybox /out/$a; done

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /tron-indexer /tron-indexer
# distroless has no shell and no http client. Docker's HEALTHCHECK and Coolify's own check (it runs
# `sh -c "curl … || wget …"` INSIDE the container) both need them, so ship one static busybox under
# all its applets (the wrapper needs sh, wget, grep, sleep). ~1 MB, no package manager.
COPY --from=applets /out/ /bin/
# Every hub component starts through the wrapper: it applies the env overlay kept by the panel
# (mode + overrides on top of the compose env) and waits while the component is switched off.
COPY hub/with-config.sh /hub/with-config.sh
ARG SOURCE_COMMIT=unknown
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT org.opencontainers.image.source=indexer-hub/indexers/tron
USER nonroot:nonroot
ENV INDEXER_PORT=21040
EXPOSE 21040
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
  CMD wget -qO /dev/null "http://127.0.0.1:${INDEXER_PORT:-21040}/health" || exit 1
ENTRYPOINT ["/bin/sh", "/hub/with-config.sh", "/tron-indexer"]
