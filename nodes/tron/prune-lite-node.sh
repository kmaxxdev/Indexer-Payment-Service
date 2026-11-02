#!/usr/bin/env bash
# Slim a java-tron Lite FullNode back to a fresh lite snapshot.
#
# A Lite FullNode never deletes history: it starts from a snapshot (state + the last 65 536
# blocks, ~130 GB) and then keeps every new block, transaction and result, so it grows by a few
# GB a day (block / trans / transactionRetStore are almost all of it). java-tron's Toolkit
# (`db lite -o split -t snapshot`) cuts a new snapshot dataset out of the current database:
# the latest state plus the most recent 65 536 blocks (~2 days). This script does that with the
# node stopped, swaps the database, starts the node and waits until it follows the chain again;
# if the node does not come back it restores the old database.
#
# The Toolkit does NOT modify or delete the source database: it writes a new dataset next to it.
# The old database is removed by this script only after the node is back and syncing
# (KEEP_OLD=1 keeps it).
#
# Run on the host as root (the data dir belongs to root), e.g. every two months from cron:
#   17 3 1 */2 *  /opt/tron-node/prune-lite-node.sh >> /var/log/tron-node-prune.log 2>&1
#
# Env (all optional):
#   NODE_CONTAINER   container name; default: the running container whose name starts with tron-node
#   DATA_DIR         host dir mounted at /snapshot (compose: NODE_DATA_DIR); default /data/tron-node
#   TOOLKIT_VERSION  java-tron release tag for Toolkit.jar; default GreatVoyage-v4.8.2.4 (= node.Dockerfile FROM)
#   TOOLKIT_HEAP     Java heap for the Toolkit; default 8g
#   SYNC_TIMEOUT_S   how long the restarted node may take to answer and move its head; default 3600
#   MIN_FREE_GB      refuse to start below this much free space on DATA_DIR; default 200
#   KEEP_OLD=1       keep database.old-<time> after a successful run
#   DRY_RUN=1        only check and print what would happen
set -euo pipefail

DATA_DIR="${DATA_DIR:-/data/tron-node}"
TOOLKIT_HEAP="${TOOLKIT_HEAP:-8g}"
SYNC_TIMEOUT_S="${SYNC_TIMEOUT_S:-3600}"
MIN_FREE_GB="${MIN_FREE_GB:-200}"
DB="$DATA_DIR/output-directory/database"
WORK="$DATA_DIR/prune-work"
TOOLS="$DATA_DIR/tools"
LOCK="$DATA_DIR/.prune.lock"
STAMP="$(date -u +%Y%m%d-%H%M%S)"

log() { echo "[$(date -u +%FT%TZ)] $*"; }
die() { log "ERROR: $*"; exit 1; }

[ "$(id -u)" = 0 ] || die "run as root (the node data dir belongs to root)"
command -v docker >/dev/null || die "docker not found"
[ -d "$DB" ] || die "no database at $DB (set DATA_DIR)"

exec 9>"$LOCK"
flock -n 9 || die "another prune is running ($LOCK)"

NODE_CONTAINER="${NODE_CONTAINER:-$(docker ps --format '{{.Names}}' | grep -m1 '^tron-node' || true)}"
[ -n "$NODE_CONTAINER" ] || die "no running tron-node container (set NODE_CONTAINER)"
IMAGE="$(docker inspect -f '{{.Config.Image}}' "$NODE_CONTAINER")"
MOUNT="$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/snapshot"}}{{.Source}}{{end}}{{end}}' "$NODE_CONTAINER")"
[ "$MOUNT" = "$DATA_DIR" ] || die "$NODE_CONTAINER mounts '$MOUNT' at /snapshot, not $DATA_DIR"

# The Toolkit must match the node's java-tron version: keep this default equal to the FROM tag
# of node.Dockerfile (tronprotocol/java-tron:<tag>), or pass TOOLKIT_VERSION.
TOOLKIT_VERSION="${TOOLKIT_VERSION:-GreatVoyage-v4.8.2.4}"
JAR="$TOOLS/Toolkit-$TOOLKIT_VERSION.jar"

http_head() {
  # current block number from the node's own HTTP API (inside the container: not published)
  docker exec "$NODE_CONTAINER" curl -fsS -m 10 -X POST http://127.0.0.1:8090/wallet/getnowblock 2>/dev/null \
    | grep -o '"number":[0-9]*' | head -1 | cut -d: -f2
}

DB_GB=$(( $(du -s --block-size=1G "$DB" | cut -f1) ))
FREE_GB=$(( $(df --output=avail --block-size=1G "$DATA_DIR" | tail -1) ))
log "container=$NODE_CONTAINER image=$IMAGE toolkit=$TOOLKIT_VERSION database=${DB_GB}G free=${FREE_GB}G"
[ "$FREE_GB" -ge "$MIN_FREE_GB" ] || die "only ${FREE_GB}G free, need $MIN_FREE_GB (the new dataset is written next to the old one)"

HEAD_BEFORE="$(http_head || true)"
[ -n "$HEAD_BEFORE" ] || die "the node does not answer getnowblock; not touching a node that is not healthy"
log "node head before: $HEAD_BEFORE"

if [ "${DRY_RUN:-0}" = 1 ]; then
  log "DRY_RUN: would stop $NODE_CONTAINER, split a snapshot of $DB into $WORK, swap it in and restart"
  exit 0
fi

mkdir -p "$TOOLS"
if [ ! -s "$JAR" ]; then
  URL="https://github.com/tronprotocol/java-tron/releases/download/$TOOLKIT_VERSION/Toolkit.jar"
  log "downloading $URL"
  curl -fL --retry 3 -o "$JAR.part" "$URL"
  [ "$(stat -c %s "$JAR.part")" -gt 10000000 ] || die "Toolkit.jar looks too small"
  mv "$JAR.part" "$JAR"
fi

rm -rf "$WORK"; mkdir -p "$WORK"

log "stopping $NODE_CONTAINER"
docker stop -t 180 "$NODE_CONTAINER" >/dev/null
T0=$(date +%s)

restart_node() { docker start "$NODE_CONTAINER" >/dev/null || true; }
trap 'log "interrupted: starting the node on the database it had"; restart_node' INT TERM

log "splitting a lite snapshot (heap $TOOLKIT_HEAP)"
if ! docker run --rm --entrypoint java -v "$DATA_DIR:/snapshot" "$IMAGE" \
      "-Xmx$TOOLKIT_HEAP" -jar "/snapshot/tools/$(basename "$JAR")" \
      db lite -o split -t snapshot \
      --fn-data-path /snapshot/output-directory/database \
      --dataset-path /snapshot/prune-work; then
  log "the Toolkit failed: starting the node on its untouched database"
  restart_node; rm -rf "$WORK"; exit 1
fi

# The Toolkit writes the dataset into <dataset-path>/snapshot.
NEW="$WORK/snapshot"; [ -d "$NEW" ] || NEW="$WORK"
for d in block account trans; do
  [ -d "$NEW/$d" ] || { log "the new dataset has no '$d': starting the node on its untouched database"; restart_node; exit 1; }
done
NEW_GB=$(( $(du -s --block-size=1G "$NEW" | cut -f1) ))
log "new dataset: ${NEW_GB}G (was ${DB_GB}G), split took $(( $(date +%s) - T0 ))s"

OLD="$DB.old-$STAMP"
mv "$DB" "$OLD"
mv "$NEW" "$DB"
trap - INT TERM

log "starting $NODE_CONTAINER on the new database"
docker start "$NODE_CONTAINER" >/dev/null

# Back = it answers and its head moves past where it stood before the stop.
deadline=$(( $(date +%s) + SYNC_TIMEOUT_S ))
ok=0
while [ "$(date +%s)" -lt "$deadline" ]; do
  sleep 30
  h="$(http_head || true)"
  if [ -n "$h" ] && [ "$h" -gt "$HEAD_BEFORE" ]; then ok=1; log "node head now: $h (before: $HEAD_BEFORE)"; break; fi
  log "waiting for the node (head: ${h:-no answer})"
done

if [ "$ok" != 1 ]; then
  log "the node did not come back on the new database within ${SYNC_TIMEOUT_S}s: restoring the old one"
  docker stop -t 180 "$NODE_CONTAINER" >/dev/null || true
  mv "$DB" "$DB.failed-$STAMP"
  mv "$OLD" "$DB"
  docker start "$NODE_CONTAINER" >/dev/null
  die "restored the old database; the failed one is at $DB.failed-$STAMP"
fi

if [ "${KEEP_OLD:-0}" = 1 ]; then
  log "kept the old database at $OLD"
else
  log "removing the old database $OLD"
  rm -rf "$OLD"
fi
rm -rf "$WORK"
log "done in $(( $(date +%s) - T0 ))s of downtime+catch-up; database ${DB_GB}G → $(( $(du -s --block-size=1G "$DB" | cut -f1) ))G"
