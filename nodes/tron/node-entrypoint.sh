#!/usr/bin/env bash
# Custom entrypoint for the tron-node container.
#
# Runs the config + lite-snapshot bootstrap INSIDE the node container (the java-tron
# image already ships bash/wget/tar) and then launches java-tron. Doing it here —
# instead of a separate `service_completed_successfully` init — means `docker compose
# up -d` returns immediately: the multi-hour ~61 GB download no longer blocks (and
# times out) the Coolify deploy, and every step shows up in THIS container's logs.
#
# Idempotent: config + snapshot are only fetched when missing, so restarts are cheap.
set -euo pipefail

DATA=/snapshot
CONFIG="$DATA/config.conf"
OUTDIR="$DATA/output-directory"

SNAPSHOT_URL="${SNAPSHOT_URL:-}"
SNAPSHOT_BASE="${SNAPSHOT_BASE:-http://34.143.247.77}"
CONFIG_URL="${CONFIG_URL:-https://raw.githubusercontent.com/tronprotocol/tron-deployment/master/main_net_config.conf}"
P2P_PORT="${P2P_PORT:-20018}"
# Per-API HTTP read/write rate limit (qps) the node grants. The self-hosted node is a generous ceiling;
# each consuming service (indexer TRON_MAX_QPS, wallet sweep concurrency) self-throttles LOCALLY under it.
# Change this + restart the node to raise/lower it (default 10000; node global.qps is 50000).
NODE_HTTP_QPS="${NODE_HTTP_QPS:-10000}"

mkdir -p "$DATA"

# 1) Mainnet config (canonical) + the lite-node override + a high, non-default p2p
#    listen port (must match the host mapping so peers get a reachable port).
if [ ! -f "$CONFIG" ]; then
  echo "[init] fetching config: $CONFIG_URL"
  wget -q -O "$CONFIG" "$CONFIG_URL"
  printf '\n# lite full node\nnode.openHistoryQueryWhenLiteFN = true\nnode.listen.port = %s\n' "$P2P_PORT" >> "$CONFIG"
  echo "[init] config ready (p2p $P2P_PORT)"
fi

# 1b) HTTP rate limits — managed on EVERY boot from $NODE_HTTP_QPS (idempotent: the marked block is stripped
#     then re-appended, so changing the env + restart updates it). The stock config leaves the per-API default
#     at qps=1000; we raise the read/write endpoints the indexer + wallet use. HOCON last-write wins, so this
#     tail assignment overrides the empty rate.limiter.http earlier in the file. Trailing comma is HOCON-legal.
sed -i '/# MERIDIAN-RATELIMIT-BEGIN/,/# MERIDIAN-RATELIMIT-END/d' "$CONFIG"
{
  echo "# MERIDIAN-RATELIMIT-BEGIN (managed by entrypoint from NODE_HTTP_QPS)"
  echo "rate.limiter.http = ["
  for c in GetAccountServlet GetAccountResourceServlet TriggerConstantContractServlet GetNowBlockServlet \
           GetBlockByNumServlet GetTransactionInfoByBlockNumServlet GetTransactionInfoByIdServlet \
           TriggerSmartContractServlet CreateTransactionServlet BroadcastTransactionServlet; do
    echo "  { component = \"$c\", strategy = \"QpsRateLimiterAdapter\", paramString = \"qps=$NODE_HTTP_QPS\" },"
  done
  echo "]"
  echo "# MERIDIAN-RATELIMIT-END"
} >> "$CONFIG"
echo "[init] rate.limiter.http → qps=$NODE_HTTP_QPS for read/write APIs"

# 1c) Constant-contract (view) call support. java-tron defaults `vm.supportConstant = false`, so
#     triggerconstantcontract (balanceOf, energy estimation) is REJECTED with "this node does not
#     support constant". The USDT/TRC20 sweep needs it (the native-TRX sweep does not). Managed on every
#     boot (marked block, idempotent); HOCON last-write wins, so this tail assignment overrides the stock
#     `vm { supportConstant = false }`. Read-only calls, capped by the rate limiter above.
sed -i '/# MERIDIAN-VM-BEGIN/,/# MERIDIAN-VM-END/d' "$CONFIG"
{
  echo "# MERIDIAN-VM-BEGIN (managed by entrypoint)"
  echo "vm.supportConstant = true"
  echo "# MERIDIAN-VM-END"
} >> "$CONFIG"
echo "[init] vm.supportConstant = true (enables triggerconstantcontract for the USDT sweep)"

# 1d) Pruning. A Lite FullNode never deletes history: it starts from a snapshot (state + the last
#     65 536 blocks) and then keeps every block, transaction and result, ~2-3 GB a day. java-tron's
#     Toolkit (baked in at /node/Toolkit.jar) cuts a fresh lite snapshot out of the database while
#     the node is stopped, which is why it runs here, before java-tron starts:
#       * `touch /snapshot/.prune-requested` (Coolify Scheduled Task, Terminal, or on the host in the
#         data dir) asks for it: the watcher below stops java-tron within a minute, the container
#         restarts (restart: unless-stopped) and this block splits + swaps the database;
#       * PRUNE_AT_GB > 0 asks for it automatically, once a day at PRUNE_HOUR (UTC), when the
#         database is bigger than that and there is room for the new dataset.
#     The Toolkit never touches the source database. The old one is kept as database.old-<time>
#     until the node follows the chain again (head past where it stood), then removed. If the node
#     does not get there within PRUNE_SYNC_TIMEOUT_S, or fails to start 3 times, the old database
#     is put back (the new one is kept as database.failed-<time> for a look).
DB="$OUTDIR/database"
PRUNE_REQ="$DATA/.prune-requested"   # contents: the head before the stop (written by the watcher)
PRUNE_PENDING="$DATA/.prune-pending" # a swapped-in database not proven yet: head=, old=, attempts=
PRUNE_ROLLBACK="$DATA/.prune-rollback"
PRUNE_RUNNING="$DATA/.prune-running"
PRUNE_WORK="$DATA/prune-work"
plog() { echo "[prune] $(date -u +%FT%TZ) $*"; }
# A non-number in a limit would make `[ -lt ]` error out, which bash reads as "false": the free-space
# guard would pass. Bad values fall back to the default, loudly.
int_env() {  # name default
  local v="${!1:-$2}"
  case "$v" in
    ''|*[!0-9]*) plog "$1='$v' is not a whole number: using $2" >&2; echo "$2" ;;
    *) echo "$v" ;;
  esac
}
PRUNE_AT_GB="$(int_env PRUNE_AT_GB 0)"
PRUNE_HOUR="$(int_env PRUNE_HOUR 3)"
PRUNE_MIN_FREE_GB="$(int_env PRUNE_MIN_FREE_GB 200)"
PRUNE_SYNC_TIMEOUT_S="$(int_env PRUNE_SYNC_TIMEOUT_S 3600)"
PRUNE_HEAP="${PRUNE_HEAP:-8g}"
case "$PRUNE_HEAP" in [0-9]*[mMgG]) ;; *) plog "PRUNE_HEAP='$PRUNE_HEAP' is not like 8g: using 8g"; PRUNE_HEAP=8g ;; esac
free_gb() { df --output=avail -BG "$DATA" | tail -1 | tr -dc 0-9; }
db_gb() { du -s --block-size=1G "$DB" 2>/dev/null | cut -f1; }
pending_get() { sed -n "s/^$1=//p" "$PRUNE_PENDING" 2>/dev/null | head -1; }
# One JSON line per prune event for the panel (docs/PLAN.md): event, database size, free space, detail.
PRUNE_HISTORY="$DATA/.prune-history.jsonl"
phist() {
  local detail="${2:-}"
  detail="${detail//\\/\\\\}"; detail="${detail//\"/\\\"}"
  printf '{"at":"%s","event":"%s","db_gb":%s,"free_gb":%s,"detail":"%s"}\n' \
    "$(date -u +%FT%TZ)" "$1" "$(n="$(db_gb)"; echo "${n:-null}")" "$(n="$(free_gb)"; echo "${n:-null}")" "$detail" \
    >> "$PRUNE_HISTORY" || true
}

prune_restore() {
  local old; old="$(pending_get old)"
  if [ -z "$old" ] || [ ! -d "$old" ]; then
    plog "cannot restore: the old database ${old:-?} is gone; keeping the current one"
    rm -f "$PRUNE_PENDING" "$PRUNE_ROLLBACK"; return
  fi
  if [ -d "$DB" ]; then mv "$DB" "$DB.failed-$(date -u +%Y%m%d-%H%M%S)"; fi
  mv "$old" "$DB"
  rm -f "$PRUNE_PENDING" "$PRUNE_ROLLBACK"
  plog "restored the old database ($1); the new one is kept as $DB.failed-* — remove it by hand"
  phist restored "$1"
}

if [ -f "$PRUNE_RUNNING" ]; then
  plog "a previous split was interrupted; the database was not touched"
  rm -rf "$PRUNE_WORK" "$PRUNE_RUNNING"
fi

if [ -f "$PRUNE_PENDING" ]; then
  if [ -f "$PRUNE_ROLLBACK" ]; then
    prune_restore "the node did not follow the chain within ${PRUNE_SYNC_TIMEOUT_S}s"
  elif [ ! -d "$DB" ]; then
    prune_restore "the swap was interrupted"
  else
    attempts=$(( $(pending_get attempts || echo 0) + 1 ))
    sed -i "s/^attempts=.*/attempts=$attempts/" "$PRUNE_PENDING"
    if [ "$attempts" -gt 3 ]; then
      prune_restore "the node did not come up on the new database in 3 starts"
    else
      plog "start $attempts on the new database; the old one stays until the node follows the chain"
    fi
  fi
  rm -f "$PRUNE_REQ"
elif [ -f "$PRUNE_REQ" ] && [ -d "$DB" ]; then
  head_before="$(grep -o '^[0-9]*' "$PRUNE_REQ" | head -1 || true)"
  touch "$PRUNE_RUNNING"   # before the request goes away, so the state never reads idle meanwhile
  rm -f "$PRUNE_REQ"
  free="$(free_gb)"; size="$(db_gb)"
  plog "requested: database ${size}G, free ${free}G, head before ${head_before:-unknown}"
  phist requested "head ${head_before:-unknown}"
  case "$free" in ''|*[!0-9]*) free=0 ;; esac
  if [ "$free" -lt "$PRUNE_MIN_FREE_GB" ]; then
    plog "skipped: only ${free}G free, need $PRUNE_MIN_FREE_GB (the new dataset is written next to the old one)"
    phist skipped "only ${free}G free, need $PRUNE_MIN_FREE_GB"
    rm -f "$PRUNE_RUNNING"
  else
    rm -rf "$PRUNE_WORK"; mkdir -p "$PRUNE_WORK"
    t0=$(date +%s)
    plog "splitting a lite snapshot with the Toolkit (heap $PRUNE_HEAP); the node is down meanwhile"
    if (cd "$PRUNE_WORK" && java "-Xmx$PRUNE_HEAP" -jar /node/Toolkit.jar db lite -o split -t snapshot \
          --fn-data-path "$DB" --dataset-path "$PRUNE_WORK"); then
      new="$PRUNE_WORK/snapshot"; [ -d "$new" ] || new="$PRUNE_WORK"
      ok=1; for d in block account trans; do [ -d "$new/$d" ] || { ok=0; plog "the new dataset has no '$d'"; }; done
      if [ "$ok" = 1 ]; then
        old="$DB.old-$(date -u +%Y%m%d-%H%M%S)"
        printf 'head=%s\nold=%s\nattempts=1\n' "${head_before:-0}" "$old" > "$PRUNE_PENDING"
        mv "$DB" "$old"
        mv "$new" "$DB"
        plog "swapped in the new database ($(db_gb)G, was ${size}G) after $(( $(date +%s) - t0 ))s; the old one is $old"
        phist swapped "was ${size}G, split took $(( $(date +%s) - t0 ))s"
      else
        plog "starting on the untouched database"
        phist split_failed "the new dataset is incomplete"
      fi
    else
      plog "the Toolkit failed after $(( $(date +%s) - t0 ))s: starting on the untouched database"
      phist split_failed "the Toolkit failed after $(( $(date +%s) - t0 ))s"
    fi
    rm -rf "$PRUNE_WORK" "$PRUNE_RUNNING"
  fi
fi

# 2) Lite snapshot — only if the chain DB isn't already extracted.
if [ ! -d "$OUTDIR/database" ]; then
  URL="$SNAPSHOT_URL"
  if [ -z "$URL" ]; then
    echo "[init] resolving newest snapshot under $SNAPSHOT_BASE"
    DIR=$(wget -q -O - "$SNAPSHOT_BASE/" | grep -oE 'backup[0-9]{8}' | sort -u | tail -1 || true)
    [ -n "$DIR" ] || { echo "[init] FATAL: could not resolve a snapshot dir from $SNAPSHOT_BASE"; exit 1; }
    URL="$SNAPSHOT_BASE/$DIR/LiteFullNode_output-directory.tgz"
  fi
  echo "[init] downloading + extracting lite snapshot (~61 GB — this runs for a while):"
  echo "[init]   $URL"
  cd "$DATA"
  # Stream straight onto the mounted (big) disk. On any failure, scrub the partial so
  # the next restart re-fetches cleanly instead of booting a half-written DB.
  if ! wget --progress=dot:giga -O - "$URL" | tar -zxf - ; then
    echo "[init] FATAL: snapshot download/extract failed — removing partial $OUTDIR"
    rm -rf "$OUTDIR"
    exit 1
  fi
  echo "[init] snapshot ready at $OUTDIR"
else
  echo "[init] snapshot already present — skipping download"
fi

# 3) Prune watcher, alongside java-tron (it stays a child of PID 1 after the exec). Every minute:
#    proves a swapped-in database (the head moves past where it stood → the old one is removed) or
#    asks for a rollback after PRUNE_SYNC_TIMEOUT_S; stops java-tron when a prune is requested;
#    once a day at PRUNE_HOUR requests one itself when PRUNE_AT_GB is set and exceeded.
prune_watch() {
  set +e  # a failed probe must not end the watcher (set -e is inherited from the script)
  local h first="" t0 want old last_day="" size free
  t0=$(date +%s)
  while sleep 60; do
    h="$(curl -fsS -m 10 -X POST http://127.0.0.1:8090/wallet/getnowblock 2>/dev/null \
          | grep -o '"number":[0-9]*' | head -1 | cut -d: -f2 || true)"
    if [ -f "$PRUNE_PENDING" ]; then
      want="$(pending_get head)"
      if [ -n "$h" ]; then
        [ -n "$first" ] || first="$h"
        if [ "$h" -gt "${want:-0}" ] && [ "$h" -gt "$first" ]; then
          old="$(pending_get old)"
          plog "the node follows the chain on the new database (head $h, before the prune ${want:-?}); removing $old"
          rm -f "$PRUNE_PENDING"
          case "$old" in "$DB".old-*) rm -rf "$old" ;; esac
          plog "done: database $(db_gb)G, free $(free_gb)G"
          phist proved "head $h"
          continue
        fi
      fi
      if [ $(( $(date +%s) - t0 )) -gt "$PRUNE_SYNC_TIMEOUT_S" ]; then
        plog "the node did not follow the chain within ${PRUNE_SYNC_TIMEOUT_S}s (head ${h:-none}): restarting to restore the old database"
        touch "$PRUNE_ROLLBACK"; kill -TERM 1; return
      fi
      continue
    fi
    if [ ! -f "$PRUNE_REQ" ] && [ "$PRUNE_AT_GB" -gt 0 ] && [ -n "$h" ] \
       && [ "$(date -u +%H)" -eq "$PRUNE_HOUR" ] && [ "$last_day" != "$(date -u +%F)" ]; then
      last_day="$(date -u +%F)"
      size="$(db_gb)"; free="$(free_gb)"
      case "$size" in ''|*[!0-9]*) size=0 ;; esac
      case "$free" in ''|*[!0-9]*) free=0 ;; esac
      if [ "$size" -gt "$PRUNE_AT_GB" ]; then
        if [ "$free" -ge "$PRUNE_MIN_FREE_GB" ]; then
          plog "database ${size}G > PRUNE_AT_GB=$PRUNE_AT_GB: requesting a prune"
          touch "$PRUNE_REQ"
        else
          plog "database ${size}G > PRUNE_AT_GB=$PRUNE_AT_GB but only ${free}G free (need $PRUNE_MIN_FREE_GB): not pruning"
        fi
      fi
    fi
    if [ -f "$PRUNE_REQ" ]; then
      [ -s "$PRUNE_REQ" ] || echo "${h:-}" > "$PRUNE_REQ"
      plog "prune requested: stopping java-tron (head ${h:-unknown}); the container restarts and prunes"
      kill -TERM 1; return
    fi
  done
}
prune_watch &

echo "[init] launching java-tron: /java-tron/bin/FullNode $*"
cd /java-tron
exec /java-tron/bin/FullNode "$@"
