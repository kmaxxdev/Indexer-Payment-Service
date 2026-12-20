# Moving from the separate resources (prod-host)


The hub replaces these Coolify resources on prod-host (checked 2026-10-11):
- `tron-lite-node` (`tron-node` + `node-gateway`, domain `tron-node.example.net`, P2P 20018, data `/data/tron-node`);
- `tron-indexer` (`10.0.5.1:20040`, domain `tron-indexer.example.net`, tenants meridian=0, polaris=1, zenith=2)
  and its `dragonfly-for-tron-node` (`:3154`);
- `solana-wallet-indexer` (`:21041`) + `solana-dragonfly` (`:17115`), `ton-wallet-indexer` (`:21042`) +
  `ton-dragonfly` (`:17125`), zenith only, webhooks on `hooks.app-zenith.example`.

No EVM indexer runs there yet. Everything moves to `hub.example.net`; the old domains
(`tron-node.example.net`, `tron-indexer.example.net`, `hooks.app-zenith.example`) go away with the old
resources. The wallets keep their `X-Node-Token` (the hub's `NODE_TOKEN` is the gateway's) and change only
the URL; the webhooks get new URLs, so the old ones are deleted at Helius and tonapi.

### A. Before the window (nothing in production changes)
1. Create the Coolify resource (see Coolify above). Four ports are still held by the old resources, so
   deploy with temporary ones:
   `TRON_INDEXER_PUBLISH_PORT=30040`, `SOL_INDEXER_PUBLISH_PORT=31041`, `TON_INDEXER_PUBLISH_PORT=31042`,
   `P2P_PORT=30018`, `PUMPFUN_OBSERVER_PUBLISH_PORT=31220`.
   Switch everything off: `TRON_NODE_DISABLED=1` and every `*_INDEXER_DISABLED=1`.
   Domain: only `edge` → `https://hub.example.net:8080`. Set `HUB_PUBLIC_HOST=hub.example.net` and
   `HUB_PANEL_MASK` (`openssl rand -hex 12`).
2. Copy from the old resources: `NODE_TOKEN` (the gateway's, so the wallets keep theirs), `HELIUS_API_KEY`,
   `HELIUS_RPC_URL`, `HELIUS_WEBHOOK_SECRET`, `TONAPI_KEY`, `TONAPI_WEBHOOK_SECRET`,
   `HELIUS_WEBHOOK_URL=https://hub.example.net/hooks/solana/helius`, `TONAPI_WEBHOOK_URL=https://hub.example.net/hooks/ton/tonapi`,
   `TONAPI_RPS=10`. Optional: `ETHEREUM_RPC_URLS`, `BSC_RPC_URLS` (public RPCs otherwise).
3. Deploy. In the `panel` terminal: `hub user add <login>`; log in at `https://hub.example.net/<mask>/`.
   `https://hub.example.net/` answers 503 `no available server` on purpose.
4. Import the two projects that move (meridian is switched off and stays behind). polaris is tenant 0 on
   every chain, ready for when it accepts more than TRON (a chain with no addresses yet just loads 0);
   zenith is tenant 1. DB URLs as in the old tron-indexer's env:
   ```
   POLARIS_DB='postgres://…/polaris_db' hub project import polaris --chain tron:0 --chain solana:0 --chain ton:0 \
     --chain ethereum:0 --chain bsc:0 --db-url-env POLARIS_DB
   ZENITH_DB='postgres://…/zenith_db' hub project import zenith --chain tron:1 --chain solana:1 --chain ton:1 \
     --chain ethereum:1 --chain bsc:1 --db-url-env ZENITH_DB
   ```
   Save the printed token and Dragonfly password of each. In the panel, Chains → Test on every chain.
   The ids differ from the old indexers (zenith was 0 on Solana and TON, 2 on TRON). Only Solana keys
   depend on the id, which the import below renames.

### B. The window
1. **Stop the old indexers** (Coolify → Stop): `tron-indexer`, `solana-wallet-indexer`, `ton-wallet-indexer`.
   Leave their Dragonflies running.
2. **Copy their state** in the `panel` terminal. Run each line with `--dry-run` first, look, then without:
   ```
   OLD='redis://default:<pw>@203.0.113.10:3154' hub dragonfly import --from-env OLD \
     --match 'tron:cursor:*' --match 'tron:deposits:polaris' --match 'tron:deposits:zenith'
   OLD='redis://default:<pw>@203.0.113.10:17115' hub dragonfly import --from-env OLD \
     --match 'solana:*' --rename 'solana:seen:=solana:seen:zenith:'
   OLD='redis://default:<pw>@203.0.113.10:17125' hub dragonfly import --from-env OLD --match 'ton:*'
   ```
   These carry the TRON cursor, the deposit streams with their consumer groups (polaris's group is
   `polaris`) and the seen markers, so nothing is skipped or re-sent. Solana's seen markers belong to
   tenant 0 without a namespace; zenith becomes tenant 1, whose markers carry its name, hence `--rename`.
   meridian's stream stays behind.
3. **Stop the old node gracefully:** on the host `docker stop -t 300 <old tron-node container>`, then Stop the
   `tron-lite-node` resource. A 10 s stop can corrupt the database.
4. **Hub env:** `P2P_PORT=20018` (the existing `config.conf` listens there). Redeploy.
5. **Switch on in the panel:** tron-node (log: "snapshot already present", then java-tron syncs from where it
   stopped; java-tron goes 4.8.2.1 → 4.8.2.3, same database), then the tron, sol, ton, ethereum and bsc
   indexers. Polygon, Base, Arbitrum and Optimism stay off until a project needs them. SOL and TON create their webhooks on the new URLs at start, with the imported address assignment.
6. **Point the projects at the hub** (redeploy each). `DRAGONFLY_URL` stays on the project's own Dragonfly.
   - polaris payments: `STREAM_DRAGONFLY_URL=redis://polaris:<pw>@10.0.5.1:21640`,
     `INDEXER_URL=http://10.0.5.1:21000/v1/tron`, `INDEXER_ADMIN_TOKEN=<project token>`.
   - zenith payments: `STREAM_DRAGONFLY_URL=redis://zenith:<pw>@10.0.5.1:21640`, delete
     `STREAM_DRAGONFLY_URL_TRON|SOLANA|TON` and `INDEXER_ADMIN_TOKEN_TRON`, `INDEXER_ADMIN_TOKEN=<project token>`,
     `INDEXER_URL_TRON|SOLANA|TON=http://10.0.5.1:21000/v1/tron|solana|ton`.
   - zenith backend: the same `INDEXER_URL_*` and token, and `INDEXER_TENANT=zenith` (it says `appzenith`).
   - The wallets (polaris, zenith): `TRON_HTTP_ENDPOINTS=http://10.0.5.1:21000/node/tron`;
     `TRON_NODE_TOKEN` stays.
7. **Check:** the project pages (watched counts, indexer state), payments logs (consumer reading, no count
   drift), a small test deposit per chain if possible.
8. **Prune the node** once it follows the chain: TRON node page → Prune. The node stops, the Toolkit cuts a
   new lite database next to the old one (TRON deposits and sweeps pause meanwhile), the node restarts on it,
   and the old database is removed once the head moves on, or put back on failure. Then set `PRUNE_AT_GB`
   (e.g. 300) for the daily automatic prune.

### C. Afterwards
Delete the old webhooks (URL on `hooks.app-zenith.example`) in the Helius dashboard and at tonapi, or both
sets keep being billed. Delete the old resources and their three Dragonflies after a day. To accept ETH/BSC, zenith needs
`PAYMENTS_NETWORKS=…,ethereum,bsc`, `INDEXER_URL_ETHEREUM|BSC` and the admin switch.

If the cursors were not imported: TRON starts at the current block, so set `TRON_START_BLOCK` (panel →
tron-indexer → overrides) to the last block the old indexer finished before its first start; EVM the same
with `EVM_START_BLOCK`; Solana and TON walk recent history in their periodic backfill. Starting earlier
is safe: the payments drop duplicates.
