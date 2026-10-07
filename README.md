# indexer-hub

Every chain indexer we run, the TRON node and the pump.fun trades observer in one repo and one
Docker Compose stack, with a control panel to switch components on and off, change their providers
(own node / QuickNode / Helius / TronGrid …), prune the TRON node, route domains and manage tokens.
Projects (app-zenith, meridian, polaris, falcon) are tenants: they read the deposit streams and call
the indexers' `/watch` API over the host's private address.

| component | what | source |
|---|---|---|
| `tron-node` | java-tron Lite FullNode, self-pruning (`nodes/tron`) | |
| `tron-indexer`, `sol-indexer`, `ton-indexer`, `ethereum-indexer`, `bsc-indexer` | Rust deposit indexers (`indexers/*`), each with its own Dragonfly | app-zenith |
| `pumpfun-observer` | Go pump.fun + PumpSwap trades observer, ingest mode (`observers/pumpfun`) | falcon |
| `edge` | Caddy, all public domains/paths, configured by the panel (`edge`) | |
| `panel` | web panel + `hub` CLI (`panel`) | |

How it fits together, the panel's API and the contracts between the pieces: `docs/PLAN.md`.

## Panel

- Accounts exist only through the CLI in the panel container (Coolify → the `panel` service →
  Terminal, or `docker exec -it <panel container> hub …`):
  `hub user add <login>` prints a generated password once; `hub user reset|disable|enable|delete
  <login>`, `hub user list`, `hub sessions revoke <login>`.
- Every component starts through `hub/with-config.sh`: the compose env is the default, the panel's
  **mode** (e.g. TRON indexer: own node / TronGrid; EVM: QuickNode / own node / public; Solana and
  the observer: Helius) and **overrides** go on top, and a component switched off waits instead of
  running. Changes apply on the component's restart (the panel offers "save & restart"). Secrets are
  stored encrypted with `HUB_MASTER_KEY` and masked in the UI.
- TRON node page: database size and free disk, head vs TronGrid, running java-tron vs the latest
  release (mandatory ones flagged), "Prune now", prune history and the `PRUNE_*` settings.
- Routes: host + path → component or URL, optional token header and IP allowlist; "Apply" pushes
  them to the edge. Tokens: created in the panel (shown once) or from env (`NODE_TOKEN`).

## Coolify

1. New resource → Docker Compose, this repo, branch `main`, Base Directory `/`, Docker Compose
   Location `/compose.yaml`.
2. Environment Variables: from `.env.example`. Required: `HUB_MASTER_KEY`, `HUB_INTERNAL_TOKEN`,
   `HUB_DRAGONFLY_PASSWORD` (each `openssl rand -hex 32`; never change `HUB_MASTER_KEY` later),
   `*_INDEXER_ADMIN_TOKEN` (the projects already use these: keep the current values), the tenants
   (`<CHAIN>_TENANT_IDS`, `_<n>_NAME`, `_DATABASE_URL`, `_SQL`, `_STREAM`), provider keys, webhook
   URLs and secrets, `NODE_TOKEN`, `HUB_NODE_HOST`, `HUB_HOOKS_HOST`.
3. Domains: `panel` → `https://hub.<domain>:8080`; `edge` → `https://node.<domain>:8080,https://hooks.<domain>:8080`
   (every host you route in the panel).
4. Deploy, then in the panel container: `hub user add <login>`.

Published on `HUB_BIND_IP` (10.0.5.1) for the projects: indexers 20040 (tron), 21041 (sol),
21042 (ton), 21043 (ethereum), 21044 (bsc); their Dragonflies 20011, 21641, 21642, 21643, 21644;
observer health 11220. Each can be changed with `<NAME>_PUBLISH_PORT`.

## Moving from the separate resources

The hub replaces resources that are running now; ports and the node's data directory are the same,
so the old ones must stop first.

1. Prepare the hub resource with all env, do not deploy yet.
2. Copy the state of each old Dragonfly (cursors, seen markers, the deposit streams the projects read)
   so nothing is re-read or lost: on the server, for each indexer, `docker exec <old dragonfly>
   redis-cli -a <password> SAVE`, then copy its `/data/dump*` into the new volume
   (`indexer-hub_<chain>_dragonfly`, created by a first `docker volume create` or the first deploy
   with the indexers switched off).
3. Stop the old TRON node resource (two java-tron must never open `/data/tron-node` at once), the
   old indexers and their Dragonflies.
4. Deploy the hub. The TRON node starts on its existing database (with java-tron 4.8.2.3), the
   indexers continue from their cursors.
5. Point the projects at the hub where addresses changed (the defaults keep the old ones), check the
   indexers' `/status` in the panel, then delete the old resources.

Without step 2 the indexers start from fresh cursors: the TRON indexer re-reads
`TRON_INDEXER_BACKFILL_BLOCKS` (1500 ≈ 75 min) back, the EVM indexers can be started from a block
with an `EVM_START_BLOCK` override; the projects' payments drop duplicates by transaction id.

## Development

- Rust indexers: `cd indexers/<x> && cargo test`.
- Observer: `cd observers/pumpfun && go build ./... && go vet ./...`.
- Panel: `panel/README.md`.
- Images: `docker build -f <component>/Dockerfile .` from the repo root (paths in each Dockerfile).
- Never run the stack with production env on a workstation: the indexers would write into the
  production streams.
