# panel

The indexer-hub control panel: one Node 24 process (Hono + `node:sqlite`) that

- serves the web UI (`panel/web/dist`, SPA fallback) and the JSON API under `/api` on `HUB_PORT` (8080);
- serves the component env overlays to `hub/with-config.sh` on `HUB_INTERNAL_PORT` (8081);
- polls container state, health, stats, disk, and the components' own status endpoints;
- starts / stops / restarts / execs into the containers of **its own compose project only**
  (Docker socket), and only for the ids in `src/server/components.ts`;
- builds the edge (Caddy) config from the routes and pushes it over `/run/edge/admin.sock`;
- ships the `hub` CLI for users (there is no sign-up or password change in the UI).

The contract is `docs/PLAN.md`; the API shapes are `src/shared/types.ts`.

## Run

```sh
pnpm install
pnpm test          # node --test, TypeScript run directly by Node 24
pnpm typecheck
pnpm build         # tsc → dist/
HUB_MASTER_KEY=$(openssl rand -hex 32) HUB_INTERNAL_TOKEN=$(openssl rand -hex 24) \
HUB_DB_PATH=./hub.db HUB_INSECURE_COOKIE=1 HUB_PROJECT=<compose project> pnpm start
node dist/cli.js user add admin   # same HUB_DB_PATH
```

Image (build context = repo root): `docker build -f panel/Dockerfile .`; inside the container
`hub user add <login>` prints a generated password once.

The image runs as root: the Docker socket is root-equivalent on the host anyway, and Caddy creates
the admin socket as root with mode 0755. Mount `/var/run/docker.sock`, the `edge_admin` volume at
`/run/edge` and a volume at `/data`.

## Env

| key | default | |
|---|---|---|
| `HUB_MASTER_KEY` | required | 64 hex chars; encrypts every stored secret (AES-256-GCM). Never change it. |
| `HUB_INTERNAL_TOKEN` | required | `X-Hub-Token` the wrappers send to `/internal/env/:id` (≥ 16 chars) |
| `HUB_DB_PATH` | `/data/hub.db` | SQLite file |
| `HUB_PORT` / `HUB_INTERNAL_PORT` | 8080 / 8081 | UI + `/api` / `/internal/env/:id` + `/internal/health` |
| `HUB_LISTEN_HOST` | `0.0.0.0` | bind address of both servers |
| `HUB_WEB_DIR` | `<app>/web/dist` | built web UI |
| `HUB_INSECURE_COOKIE` | off | `1` drops `Secure` from the session cookie (local http only) |
| `HUB_PROJECT` | from own labels | compose project; default: the `com.docker.compose.project` label of the panel's own container (`docker inspect $(hostname)`). Unknown → a warning and no container is touched. |
| `DOCKER_SOCKET` | `/var/run/docker.sock` | |
| `HUB_EDGE_ADMIN_SOCKET` | `/run/edge/admin.sock` | where the panel reaches Caddy's admin API |
| `HUB_EDGE_ADMIN_LISTEN` | `unix//run/edge/admin.sock` | admin listen written into the pushed config (must equal `edge/base.json`) |
| `HUB_NODE_HOST`, `HUB_HOOKS_HOST` | | default routes seeded on the first boot |
| `NODE_TOKEN`, `HUB_TOKEN_<NAME>` | | env tokens (read-only in the UI; ids `env:NODE_TOKEN`, `env:HUB_TOKEN_<NAME>`) |
| `HUB_TRUSTED_PROXIES` | RFC 1918 + loopback + ULA | comma CIDRs whose `X-Forwarded-For` is believed, by the panel (client IP) and by the edge (`trusted_proxies`) |

## Security behaviour

- **Login**: the attempt is counted before the password is checked (refunded on success). Hard
  limits: 10 per client address (IPv6 by /64) and 10 per login from one address per 15 min (a
  stranger cannot lock the owner out); soft: past 50 per login from everywhere every attempt waits
  2 s. At most 2 password checks (scrypt) run at once with 8 queued, beyond that 429 `busy`.
  Logins that are not valid names share one bucket.
- **Session cookie** `__Host-hub_session` (Secure, Path=/, no Domain); `hub_session` without
  Secure only with `HUB_INSECURE_COOKIE=1`.
- **Master key**: a check value is encrypted on the first boot; a later boot with another
  `HUB_MASTER_KEY` refuses to start. A single stored value that cannot be decrypted is skipped
  (its key name is logged, never the value) instead of failing the overlay or the edge push.
- **/internal/env/:id** answers only when the caller's source address is an address of that
  component's container (own project; cached 30 s, re-resolved on a miss), plus `X-Hub-Token`:
  401 wrong token, 403 wrong container, 404 unknown id.
- **Overrides** never touch `HUB_*`, `LD_*`, `BASH_ENV`, `ENV`, `PATH`, `IFS`, `PS4`, `SHELLOPTS`,
  `BASHOPTS`, `PROMPT_COMMAND`, `HOME`, `TMPDIR`, `JAVA_TOOL_OPTIONS`, `_JAVA_OPTIONS`,
  `JDK_JAVA_OPTIONS`, `NODE_OPTIONS`, `GODEBUG` (400 `reserved_key`). tron-node `PRUNE_AT_GB`,
  `PRUNE_MIN_FREE_GB`, `PRUNE_SYNC_TIMEOUT_S` must be non-negative integers, `PRUNE_HOUR` 0-23,
  `PRUNE_HEAP` like `8g`.
- **Prune guard**: stop/restart/switch-off of tron-node and env/mode saves with `?apply=restart`
  answer 409 `prune_in_progress` while a prune is requested/running/pending/rolling back;
  `?force=1` (or `"force": true` in the body) overrides.
- **Routes**: custom upstreams `panel`, `edge`, `localhost`, loopback, link-local and unspecified
  addresses are refused (400 `upstream_not_allowed`); host and path prefix are unique case-insensitively.
- **Audit** keeps 180 days and the newest 1000 `login.failed` rows (pruned at boot and daily).

## Background work

| every | what |
|---|---|
| 15 s | container list + inspect, status calls (indexer `/status` with `X-Indexer-Token`, node `getnodeinfo` + `getnowblock` vs TronGrid, observer `/health` [+ `/internal/health-stats` when `HEALTH_INTERNAL_TOKEN`/`OBSERVER_API_KEY` is set]), TRON prune flags |
| 30 s | one-shot `docker stats` of running containers |
| 5 min | `df -Pk /snapshot` in tron-node |
| 30 min | `du -sk` of the data paths (tron-node database, Dragonfly `/data`); also after a prune finishes and on `POST /api/nodes/tron/measure` |
| 6 h | java-tron releases from GitHub (cached in the DB; retried after 10 min on errors) |

## API notes (beyond docs/PLAN.md)

- Errors are `{error: code, message}`; codes: `unauthorized`, `csrf`, `invalid_credentials`, `rate_limited`
  (429 + `Retry-After`), `bad_json`, `bad_request`, `bad_key`, `reserved_key`, `bad_value`, `bad_field`,
  `missing_field`, `unknown_mode`, `unknown_component`, `no_project`, `no_container`, `not_running`,
  `disabled`, `prune_busy`, `prune_in_progress`, `busy`, `bad_route`, `upstream_not_allowed`, `exists`, `in_use`,
  `read_only`, `not_found`, `docker_error`, `internal`.
- Every non-GET `/api` call (login included) needs `X-Requested-With: hub`.
- `ComponentDetail` adds `statusError`, `statusAt`; `env[]` rows add `description`; `modes[]` add
  `default?`, `env` (the templates) and fields add `required`, `placeholder?`; `container` adds `id`, `name`.
- `PUT …/mode` fields: absent or the masked form (`••••last4`) = keep the saved value, `''` = clear.
  `?apply=restart` restarts a running, enabled component after saving; the answer is `{ok, restarted}`.
- `PUT …/env`: `{set: {KEY: "value" | "" | null}}` — `""` = unset the variable in the component,
  `null` = drop the override. `HUB_*` wrapper keys are refused; values must be one line.
- `POST …/reveal`: `{key}` (an env key, effective value) or `{field}` (a field of the active mode).
- `POST …/start|restart` on a wrapped component that is switched off answers 409 `disabled`.
- On/off: without a panel decision the compose `HUB_DISABLED` applies (registry default when the
  container cannot be inspected: the observer off, the rest on). Only `PUT …/enabled` makes the
  overlay carry `HUB_DISABLED`; saving a mode or overrides does not.
- `GET /api/routes` → `{routes, upstreams, lastApply: {ok, at, error, dirty} | null, warnings}`; route
  create/update/delete apply to the edge at once and return `apply: {ok, at, error}` (create/update also
  `warnings`: host-less routes that take requests away from a host route) next to the result;
  `POST /api/routes/apply` → `{ok, at, error}` (502 when Caddy refused or is unreachable).
- `GET /api/tokens` → `{tokens: [{id, name, source, createdAt, last4, usedBy}]}`; `POST` `{name, value?}`
  → `{token, value}` (value shown once; generated when omitted); env tokens and tokens in use cannot be deleted.
- `GET /api/users` → `{users: [{login, createdAt, lastLoginAt, disabled, sessions}]}`;
  `POST /api/users/:login/revoke` → `{ok, revoked}`.
- `GET /api/audit` → `{entries: [{id, at, user, ip, action, target, detail}]}` (newest first; no secret values).
- `GET /api/nodes/tron` → `TronNode` in `src/shared/types.ts`.
