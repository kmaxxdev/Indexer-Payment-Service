# BNB Smart Chain "fast node" (bnb-chain geth, no trie verification) with the panel's env overlay
# wrapper. Optional and OFF by default (BSC_NODE_DISABLED=1): switch it on in the panel, then point the
# BSC indexer at it with the "Own node" mode. Build context = REPO ROOT:
#   docker build -f nodes/bsc/node.Dockerfile -t indexer-hub/bsc-node .
# The official image is Alpine (busybox sh/wget/unzip/awk + bash), everything the wrapper and the
# entrypoint need. The mainnet config.toml/genesis.json come from the same release on the first start.
ARG BSC_VERSION=v1.7.8
FROM ghcr.io/bnb-chain/bsc:${BSC_VERSION}
ARG BSC_VERSION
USER root
COPY hub/with-config.sh /hub/with-config.sh
COPY nodes/bsc/node-entrypoint.sh /node/entrypoint.sh
ENV BSC_VERSION=${BSC_VERSION}
ARG SOURCE_COMMIT=unknown
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT org.opencontainers.image.version=$BSC_VERSION
# Runs as root (compose `user: "0:0"`) so a fresh host bind of /data needs no chown; compose `init: true`
# replaces the image's tini.
ENTRYPOINT ["/bin/sh", "/hub/with-config.sh", "/bin/sh", "/node/entrypoint.sh"]
