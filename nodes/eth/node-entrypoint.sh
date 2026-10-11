#!/bin/bash
# Erigon 3 mainnet node for the hub. The flags come from env (compose defaults, panel overrides), so a
# change in the panel only needs a restart. JSON-RPC listens on 8545 for the compose network only (no
# host port): the EVM indexer's "Own node" mode uses http://eth-node:8545.
set -eu

DATA=/data
mkdir -p "$DATA"

args=(
  "--datadir=$DATA"
  "--chain=${ETH_NODE_CHAIN:-mainnet}"
  "--prune.mode=${ETH_NODE_PRUNE_MODE:-full}"
  "--http" "--http.addr=0.0.0.0" "--http.port=8545" "--http.vhosts=*"
  "--http.api=${ETH_NODE_HTTP_API:-eth,net,web3,erigon}"
  "--port=${ETH_NODE_P2P_PORT:-30303}"
  "--torrent.port=${ETH_NODE_TORRENT_PORT:-42069}"
  "--caplin.discovery.port=${ETH_NODE_CL_PORT:-4000}"
  "--caplin.discovery.tcpport=${ETH_NODE_CL_TCP_PORT:-4001}"
  "--maxpeers=${ETH_NODE_MAX_PEERS:-100}"
  "--private.api.addr=127.0.0.1:9090"
  "--log.console.verbosity=${ETH_NODE_LOG_LEVEL:-info}"
)
[ -n "${ETH_NODE_TORRENT_DOWNLOAD_RATE:-}" ] && args+=("--torrent.download.rate=$ETH_NODE_TORRENT_DOWNLOAD_RATE")
# ETH_NODE_EXTRA_ARGS: extra flags, space separated (no quoting), e.g. "--db.size.limit=8TB"
# shellcheck disable=SC2206
[ -n "${ETH_NODE_EXTRA_ARGS:-}" ] && args+=(${ETH_NODE_EXTRA_ARGS})

echo "[eth-node] erigon $(erigon --version 2>/dev/null | head -1) ${args[*]}" >&2
exec erigon "${args[@]}"
