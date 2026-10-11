# Ethereum full node: Erigon 3 (execution + its built-in Caplin consensus client, one container) with the
# panel's env overlay wrapper. Optional and OFF by default (ETH_NODE_DISABLED=1): switch it on in the
# panel, then point an EVM indexer at it with the "Own node" mode. Build context = REPO ROOT:
#   docker build -f nodes/eth/node.Dockerfile -t indexer-hub/eth-node .
# The official image is Debian slim: it has bash/grep/coreutils but no wget, which hub/with-config.sh
# needs to ask the panel for the overlay. A static busybox (musl build) supplies it under /hub/bin, appended
# to PATH so the image's own tools win.
ARG ERIGON_VERSION=v3.7.1
FROM busybox:1.36.1-musl AS busybox
ARG ERIGON_VERSION
FROM erigontech/erigon:${ERIGON_VERSION}
ARG ERIGON_VERSION
USER root
COPY --from=busybox /bin/busybox /hub/bin/busybox
RUN ln -s /hub/bin/busybox /hub/bin/wget
COPY hub/with-config.sh /hub/with-config.sh
COPY nodes/eth/node-entrypoint.sh /node/entrypoint.sh
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/hub/bin
ARG SOURCE_COMMIT=unknown
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT org.opencontainers.image.version=$ERIGON_VERSION
# Runs as root (compose `user: "0:0"`) so a fresh host bind of /data needs no chown. The base image's
# STOPSIGNAL (SIGINT) is kept: Erigon flushes its database on it (compose gives it 300 s).
ENTRYPOINT ["/bin/bash", "/hub/with-config.sh", "/bin/bash", "/node/entrypoint.sh"]
