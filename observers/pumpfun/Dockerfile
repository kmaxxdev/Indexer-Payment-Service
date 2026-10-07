# syntax=docker/dockerfile:1.7
# pumpfun-observer (Go) — pump.fun + PumpSwap trades from a Helius logs WebSocket into ClickHouse and
# the bus Dragonfly firehose (cmd/observer-dex). OBSERVER_MODE=ingest is the shared market-data
# plane. Health on HEALTH_PORT (:9090). Build context = REPO ROOT:
#   docker build -f observers/pumpfun/Dockerfile -t indexer-hub/pumpfun-observer .

FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY observers/pumpfun/go.mod observers/pumpfun/go.sum ./
RUN --mount=type=cache,id=hub-go-mod,target=/go/pkg/mod,sharing=locked go mod download
COPY observers/pumpfun/ ./
RUN --mount=type=cache,id=hub-go-mod,target=/go/pkg/mod,sharing=locked \
    --mount=type=cache,id=hub-go-build,target=/root/.cache/go-build,sharing=locked \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /observer-dex ./cmd/observer-dex

# busybox + symlinks for the applets the hub wrapper and the healthchecks use
FROM busybox:1.37.0-musl AS applets
RUN mkdir /out && cp /bin/busybox /out/busybox \
 && for a in sh wget grep sleep rm mv cat; do ln -s busybox /out/$a; done

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /observer-dex /observer-dex
# busybox: sh/wget/grep for the hub wrapper and the healthcheck.
COPY --from=applets /out/ /bin/
COPY hub/with-config.sh /hub/with-config.sh
ARG SOURCE_COMMIT=unknown
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT org.opencontainers.image.source=indexer-hub/observers/pumpfun
USER nonroot:nonroot
ENV HEALTH_PORT=:9090
EXPOSE 9090
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
  CMD wget -qO /dev/null "http://127.0.0.1${HEALTH_PORT}/health" || exit 1
ENTRYPOINT ["/bin/sh", "/hub/with-config.sh", "/observer-dex"]
