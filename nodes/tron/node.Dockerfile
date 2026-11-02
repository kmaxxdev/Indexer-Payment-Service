# java-tron Lite FullNode with the bootstrap/prune entrypoint and stdout logback baked in, so the
# node needs no bind mounts of repo files. Build context = REPO ROOT:
#   docker build -f nodes/tron/node.Dockerfile -t indexer-hub/tron-node .
# TRON_VERSION is the java-tron release of both the node and the Toolkit (they must match: the
# Toolkit prunes the node's database, see node-entrypoint.sh 1d). Mandatory releases must be
# installed before they activate: https://github.com/tronprotocol/java-tron/releases
ARG TRON_VERSION=GreatVoyage-v4.8.2.4
FROM tronprotocol/java-tron:${TRON_VERSION}
ARG TRON_VERSION
ADD https://github.com/tronprotocol/java-tron/releases/download/${TRON_VERSION}/Toolkit.jar /node/Toolkit.jar
COPY nodes/tron/node-entrypoint.sh /node/entrypoint.sh
COPY nodes/tron/logback.xml /node/logback.xml
COPY hub/with-config.sh /hub/with-config.sh
RUN chmod +x /node/entrypoint.sh
ARG SOURCE_COMMIT=unknown
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT org.opencontainers.image.version=$TRON_VERSION
# WORKDIR stays /java-tron (from the base image). The wrapper applies the panel's env overlay, the
# entrypoint preps config + snapshot, runs a requested prune, then execs /java-tron/bin/FullNode "$@"
# (args come from the compose `command`), so java-tron ends up as PID 1.
ENTRYPOINT ["/bin/bash", "/hub/with-config.sh", "/bin/bash", "/node/entrypoint.sh"]
