# indexer-hub: plan, contracts, log

One repo, one Docker Compose stack (one Coolify resource on `prod-host`) with every chain indexer
we run, the TRON node, the pump.fun trades observer, an edge router and a control panel.
Read this file first when resuming.

## Standing rules
- The owner reads Russian; code, comments and docs are English. Panel UI strings: English + Russian.
- Commits: title, blank, 1–2 sentences, blank, bullets; no prefixes, no co-author/model trailers;
  `git -c user.name="Krasnikov Maksim" -c user.email=krasnikov10.10@mail.ru`.
- Never start anything here with production env: the indexers would emit into prod streams. Local
  tests use stubs or throwaway containers only.
- Never generate production secrets; `.env.example` holds placeholders.
- Agents own disjoint directories and never commit; the orchestrator commits.

## Layout
| path | what | origin |
|---|---|---|
| `indexers/{tron,ton,sol,evm}` | Rust deposit indexers (axum, Dragonfly streams, tenants) | app-zenith `services/*-indexer` @ 4c8292f |
| `nodes/tron` | java-tron Lite FullNode image + self-pruning entrypoint | app-zenith `services/tron-indexer/node` @ 4c8292f |
| `observers/pumpfun` | Go pump.fun / PumpSwap trades observer (`cmd/observer-dex`) | falcon-monorepo-v2 `services/observer` @ cd12078 |
| `edge` | Caddy: every public domain/path, configured by the panel over a unix socket | new |
| `hub/with-config.sh` | wrapper every component starts through: pulls its env overlay from the panel | new |
| `panel` | control panel: Node 24 + Hono + `node:sqlite` server, SolidJS SPA, `hub` CLI | new |
| `compose.yaml`, `.env.example` | the stack | new |

## How the pieces talk

```
            Coolify/Traefik ──► panel:8080 (UI + /api, login)          hub.<domain>
            Coolify/Traefik ──► edge:8080 (routes from the panel)      node.<domain>, hooks.<domain>, …
panel ──docker.sock──► start/stop/restart/exec/logs/stats of containers of ITS OWN compose project
panel ──unix socket /run/edge/admin.sock──► Caddy admin API (POST /load)
component start: with-config.sh ──GET http://panel:8081/internal/env/<id>──► env overlay ──► exec binary
```

### Config precedence
compose env (from `.env` / Coolify env = the defaults) < the active **mode** of the component <
**manual overrides** saved in the panel. The panel never edits compose env; it stores overlays in
its SQLite DB (secrets AES-256-GCM encrypted with `HUB_MASTER_KEY`). A change applies on the
component's next start (the panel restarts it after saving when asked).

### Wrapper protocol (`hub/with-config.sh`)
- Env in every component: `HUB_COMPONENT=<id>`, `HUB_PANEL_URL` (default `http://panel:8081`),
  `HUB_INTERNAL_TOKEN`.
- `GET $HUB_PANEL_URL/internal/env/$HUB_COMPONENT`, header `X-Hub-Token: $HUB_INTERNAL_TOKEN`.
  200 → `text/plain`, one line per variable: `export KEY='value'` (KEY matches
  `^[A-Z_][A-Z0-9_]*$`; every `'` in a value is written as `'\''`; no other lines except `#`
  comments). An empty value means "unset this variable" → the line is `unset KEY`.
  The special variable `HUB_DISABLED='1'` means the component is switched off.
  404 → unknown component (wrapper continues on compose env). 401 → wrong token (same).
- Panel unreachable: retry every 5 s for 30 s, then start on compose env and say so in the log.
- Disabled: log once, re-fetch every 30 s, exec the binary when enabled again.
- Overlay lines are sourced by `sh` (busybox in the indexer images, bash in the node image).
- Default on/off comes from compose: each wrapped component has `HUB_DISABLED` in its env
  (`<NAME>_DISABLED`, the observer defaults to 1). For a component without a state row the panel
  shows enabled = !(container env HUB_DISABLED == "1") and emits nothing; once someone has switched
  it on or off in the panel it always emits `export HUB_DISABLED='1'` or `unset HUB_DISABLED`.
- `/internal/env/:id` answers only the container of that component (source IP check, 403
  otherwise) with the right token; the wrapper treats 401/403/404 like no answer. Dragonflies and the edge are not
  wrapped: stopping them in the panel lasts until the next deploy.
- The panel runs as root (docker socket; Caddy creates its admin socket as root).

### Components registry (panel `src/server/components.ts`)
Container lookup: label `com.docker.compose.project` == the panel's own project (read from the
panel's own container labels; the container id is the hostname) and
`com.docker.compose.service` == `service`. The panel only ever acts on these containers.

| id | label | kind | service | internal URL | status | data paths (du via exec) |
|---|---|---|---|---|---|---|
| `tron-node` | TRON node (java-tron Lite) | node | `tron-node` | `http://tron-node:8090` | POST `/wallet/getnodeinfo` | `/snapshot/output-directory/database` |
| `tron-indexer` | TRON indexer | indexer | `tron-indexer` | `http://tron-indexer:21040` | GET `/status` | — |
| `ton-indexer` | TON indexer | indexer | `ton-indexer` | `http://ton-indexer:21042` | GET `/status` | — |
| `sol-indexer` | Solana indexer | indexer | `sol-indexer` | `http://sol-indexer:21041` | GET `/status` | — |
| `ethereum-indexer` | Ethereum indexer | indexer | `ethereum-indexer` | `http://ethereum-indexer:21043` | GET `/status` | — |
| `bsc-indexer` | BNB Chain indexer | indexer | `bsc-indexer` | `http://bsc-indexer:21044` | GET `/status` | — |
| `pumpfun-observer` | pump.fun trades observer | observer | `pumpfun-observer` | `http://pumpfun-observer:9090` | GET `/health` | — |
| `tron-dragonfly` … `bsc-dragonfly` | Dragonfly (per indexer) | store | same | — | — | `/data` |
| `edge` | Edge router | edge | `edge` | — | — | — |

Indexer `/status` needs `X-Indexer-Token: <INDEXER_ADMIN_TOKEN>`; the panel reads that token from
the effective env (overlay, else the container's env from `docker inspect`).

Modes (fields are stored encrypted when `secret`; templates fill env keys, `{public}` lists are
constants in the registry):

| component | mode | fields | env |
|---|---|---|---|
| tron-indexer | `own` (default) | — | `TRON_HTTP_ENDPOINTS=http://tron-node:8090`, `TRON_API_KEY=`, `TRON_NODE_TOKEN=` |
| | `trongrid` | `api_key`* | `TRON_HTTP_ENDPOINTS=https://api.trongrid.io`, `TRON_API_KEY={api_key}` |
| | `custom` | `endpoints`, `api_key`*, `node_token`* | `TRON_HTTP_ENDPOINTS={endpoints}`, `TRON_API_KEY`, `TRON_NODE_TOKEN` |
| ethereum-indexer / bsc-indexer | `quicknode` | `url`* | `EVM_RPC_URLS={url},{public}` |
| | `own` | `url` | `EVM_RPC_URLS={url}` |
| | `public` | — | `EVM_RPC_URLS={public}` |
| sol-indexer | `helius` | `api_key`*, `rpc_url` | `HELIUS_API_KEY`, `HELIUS_RPC_URL` |
| ton-indexer | `tonapi` | `api_key`*, `base` | `TONAPI_KEY`, `TONAPI_BASE` |
| pumpfun-observer | `helius` | `api_key`* | `HELIUS_API_KEY={api_key}`, `HELIUS_WS_URL=wss://mainnet.helius-rpc.com/?api-key=` |
| | `custom` | `ws_url`*, `api_key`* | `HELIUS_WS_URL`, `HELIUS_API_KEY` |

(* = secret.) No mode chosen = compose env only.

### TRON node maintenance contract (`nodes/tron/node-entrypoint.sh`)
- Request a prune: `touch /snapshot/.prune-requested` (panel: docker exec in `tron-node`).
- State files in `/snapshot`: `.prune-requested`, `.prune-running`, `.prune-pending`
  (`head=`, `old=`, `attempts=`), `.prune-rollback`.
- History: `/snapshot/.prune-history.jsonl`, one JSON object per line:
  `{"at":"2026-10-07T03:00:00Z","event":"requested|skipped|split_failed|swapped|proved|restored","db_gb":381,"free_gb":1100,"detail":"…"}`.
- The panel shows: database size (du, cached, re-measured on demand and after a prune), free/total
  of `/snapshot` (df), state from the flag files, history, PRUNE_* settings (overlay keys), running
  java-tron version (`getnodeinfo.configNodeInfo.codeVersion`), latest release from GitHub
  (`tronprotocol/java-tron`, cached 6 h, flag "Mandatory" from the release body), head block and
  lag against TronGrid's `getnowblock`.

### Edge (Caddy) contract
- `edge` runs `caddy run --resume --config /etc/caddy/base.json`; admin API only on
  `unix//run/edge/admin.sock` (volume shared with the panel). `--resume` keeps the last pushed
  config across restarts; the panel re-pushes on its start and when routes change.
- Panel route model: `host`, `path_prefix` (`/` = all), `strip_prefix` (bool), `upstream`
  (`component:port` from a list, or a custom `http://host:port`), `auth` = none | token
  (`auth_header`, default `X-Hub-Token`; allowed token ids), `allow_ips` (CIDR list, empty = any),
  `enabled`, `note`. Order: longest path prefix first. Unknown host/path → 404. `GET /healthz` → 200.
- Caddy trusts `X-Forwarded-For` from private ranges (Traefik in front).
- Default routes seeded on first boot when the table is empty and the env is set:
  `HUB_NODE_HOST` → `/wallet/` → tron-node:8090 and `/walletsolidity/` → tron-node:8091 with header
  `X-Node-Token` and the env token `NODE_TOKEN`; `HUB_HOOKS_HOST` → `/sol/` → sol-indexer:21041,
  `/ton/` → ton-indexer:21042 (no auth: the indexers check their own webhook secrets).
- Tokens: name, value (encrypted, shown once on create; or pasted), source `panel` | `env`
  (env tokens come from `NODE_TOKEN` / `HUB_TOKEN_<NAME>` env and are read-only in the UI).

### Panel HTTP API (`/api`, JSON)
Auth: cookie `hub_session` (random 32 bytes, stored hashed, HttpOnly, Secure unless
`HUB_INSECURE_COOKIE=1`, SameSite=Strict, 24 h). Mutations also require the header
`X-Requested-With: hub`. Login rate limit: 10 failures / 15 min per IP and per login.

| method + path | body / query | answer |
|---|---|---|
| POST `/api/login` | `{login,password}` | `{user:{login}}` / 401 |
| POST `/api/logout` | | 204 |
| GET `/api/me` | | `{login}` / 401 |
| GET `/api/overview` | | `{components:[ComponentSummary], disk:{…}, versions:{…}}` |
| GET `/api/components/:id` | | `ComponentDetail` |
| POST `/api/components/:id/{start,stop,restart}` | | `{ok}` |
| PUT `/api/components/:id/enabled` | `{enabled}` | `{ok}` (also starts/stops) |
| PUT `/api/components/:id/mode` | `{mode:null|id, fields:{…}}` | `{ok}` |
| PUT `/api/components/:id/env` | `{set:{KEY:"v"|null}}` (null = drop override) | `{ok}` |
| POST `/api/components/:id/reveal` | `{key}` | `{value}` (audited) |
| GET `/api/components/:id/logs` | `?tail=300` | `{lines:[…]}` |
| GET `/api/nodes/tron` | | `TronNode` |
| POST `/api/nodes/tron/prune` | | `{ok}` |
| POST `/api/nodes/tron/measure` | | `{ok}` |
| GET/POST `/api/routes`, PUT/DELETE `/api/routes/:id`, POST `/api/routes/apply` | | |
| GET/POST `/api/tokens`, DELETE `/api/tokens/:id` | create returns the value once | |
| GET `/api/users`, POST `/api/users/:login/revoke` | | |
| GET `/api/audit` | `?limit=200` | |

Mutating calls take `?apply=restart` where it makes sense (env, mode) to restart the component
after saving. Shapes:

```ts
type ComponentSummary = {
  id: string; label: string; kind: 'node'|'indexer'|'observer'|'store'|'edge';
  enabled: boolean; mode: string|null;
  container: null | { state: string; health: string|null; startedAt: string; image: string;
                      restartCount: number; version: string|null };
  stats: null | { cpuPct: number; memBytes: number; memLimit: number };
  disk: null | { bytes: number; measuredAt: string };
  health: null | { ok: boolean; summary: string };   // from the status call
}
type ComponentDetail = ComponentSummary & {
  modes: { id: string; label: string; fields: { name: string; label: string; secret: boolean }[] }[];
  modeFields: Record<string, string>;          // secrets masked as "••••last4"
  env: { key: string; default: string|null; override: string|null; effective: string|null;
         secret: boolean; source: 'compose'|'mode'|'override' }[];
  status: unknown;                             // raw /status JSON (secrets never in it)
}
```

Masking rule: a key is secret if it matches `/(KEY|TOKEN|SECRET|PASSWORD|PASS)$/` or is one of
`EVM_RPC_URLS, HELIUS_RPC_URL, HELIUS_WS_URL, DATABASE_URL, DRAGONFLY_URL, *_DATABASE_URL,
*_DRAGONFLY_URL, CLICKHOUSE_URL, RABBIT_URL`; masked as `••••` + last 4 characters.

### CLI (`hub`, inside the panel container: `docker exec -it <panel> hub …`)
`hub user add <login>` (prints a generated 24-char password once), `hub user reset <login>`,
`hub user list`, `hub user disable <login>`, `hub user enable <login>`, `hub user delete <login>`,
`hub sessions revoke <login>`. Passwords: scrypt (N=2^15, r=8, p=1), never stored or logged in
clear. There is no sign-up or password change in the web UI.

## Plan
1. ✅ Skeleton: copy code, PLAN (this file)
2. ✅ Wrapper (tested under bash and busybox), Dockerfiles from the repo root, node history file, edge image
3. ✅ Panel server + CLI (agent), security review + fixes
4. ✅ Panel web UI (agent)
5. ✅ compose.yaml + .env.example + README (Coolify, migration from the current resources)
6. ⏳ Build every image, test the panel against stub containers, review, commit

## Log
- 2026-10-07: repo created; code copied (app-zenith 4c8292f, falcon cd12078).
- Images build from the repo root (7 components + panel); busybox applets are shipped as symlinks
  (`busybox --install` silently did nothing in distroless).
- Integration run in a throwaway project (panel, edge, real tron-indexer and observer images): CLI
  user, login/401/CSRF 403, mode switch with restart, observer off by default → switched on and off
  from the panel, edge seeded routes (401 without the node token, 404 unknown host), internal port
  refuses without the token.
- Security review (14 findings): wrapper keeps no env from overlays read while waiting; PRUNE_*
  numbers validated in the entrypoint (a bad value no longer disables the free-space guard); prune
  marked running before the request file goes; panel fixes (limiter, per-component internal auth,
  dangerous keys, master-key check, proxies, routes, upstream deny list, cookie) by the server agent.
