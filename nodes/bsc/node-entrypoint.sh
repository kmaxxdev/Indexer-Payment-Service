#!/bin/sh
# BSC fast node for the hub (https://docs.bnbchain.org/bnb-smart-chain/developers/node_operators/fast_node/).
# First start: fetch the release's mainnet config (BSC_CONFIG_URL), drop its log-to-file section (logs go
# to stdout), init the genesis. Then run geth with the fast-node flags. JSON-RPC listens on 8545 for the
# compose network only: the BSC indexer's "Own node" mode uses http://bsc-node:8545.
# Syncing from genesis takes weeks: for a quick start, unpack a community snapshot into /data/node
# (https://github.com/bnb-chain/bsc-snapshots) before switching the node on.
set -eu

DATA=/data
CONF_DIR="$DATA/config"
NODE_DIR="$DATA/node"
CONFIG_URL="${BSC_CONFIG_URL:-https://github.com/bnb-chain/bsc/releases/download/${BSC_VERSION:-v1.7.8}/mainnet.zip}"
log() { echo "[bsc-node] $*" >&2; }

mkdir -p "$CONF_DIR" "$NODE_DIR"
if [ ! -s "$CONF_DIR/config.toml" ] || [ ! -s "$CONF_DIR/genesis.json" ]; then
  log "fetching the mainnet config from $CONFIG_URL"
  tmp="$CONF_DIR/.dl"
  rm -rf "$tmp"; mkdir -p "$tmp"
  wget -q -O "$tmp/mainnet.zip" "$CONFIG_URL"
  (cd "$tmp" && busybox unzip -o -q mainnet.zip)  # the image has no unzip binary, only the applet
  src=$(dirname "$(find "$tmp" -name config.toml | head -1)")
  [ -s "$src/config.toml" ] && [ -s "$src/genesis.json" ] || { log "config.toml/genesis.json not in the archive"; exit 1; }
  awk '/^\[/{skip=($0=="[Node.LogConfig]")} !skip' "$src/config.toml" >"$CONF_DIR/config.toml.part"
  mv "$CONF_DIR/config.toml.part" "$CONF_DIR/config.toml"
  mv "$src/genesis.json" "$CONF_DIR/genesis.json"
  rm -rf "$tmp"
fi

if [ ! -d "$NODE_DIR/geth" ]; then
  log "initialising the genesis in $NODE_DIR"
  geth --datadir "$NODE_DIR" init "$CONF_DIR/genesis.json"
fi

P2P="${BSC_NODE_P2P_PORT:-30311}"
# BSC_NODE_EXTRA_ARGS: extra flags, space separated (no quoting).
# shellcheck disable=SC2086
set -- --config "$CONF_DIR/config.toml" --datadir "$NODE_DIR" \
  --tries-verify-mode "${BSC_NODE_TRIES_VERIFY_MODE:-none}" \
  --history.transactions "${BSC_NODE_TX_HISTORY:-360000}" \
  --cache "${BSC_NODE_CACHE_MB:-8000}" \
  --http --http.addr 0.0.0.0 --http.port 8545 --http.vhosts '*' \
  --http.api "${BSC_NODE_HTTP_API:-eth,net,web3,parlia}" \
  --port "$P2P" --maxpeers "${BSC_NODE_MAX_PEERS:-200}" \
  --verbosity "${BSC_NODE_VERBOSITY:-3}" \
  ${BSC_NODE_EXTRA_ARGS:-}
log "geth $*"
exec geth "$@"
