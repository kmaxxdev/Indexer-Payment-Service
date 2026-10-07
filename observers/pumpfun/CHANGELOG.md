## 3.1.0 (2026-09-22)

### 💅 Refactors

- ⚠️  rename falcon to sonar (@sonar/*, sonar-* crates and Go modules)

### ⚠️  Breaking Changes

- rename falcon to sonar (@sonar/*, sonar-* crates and Go modules)
  packages are now @sonar/*, Rust crates and binaries sonar-executor / sonar-factory, Go modules sonar-observer / sonar-pnl. Update deploy commands that filter on @falcon/* or build -p falcon-*, and RUST_LOG directives naming falcon_executor / falcon_factory.

### ❤️ Thank You

- Krasnikov Maksim

# 3.0.0 (2026-09-22)

### 🚀 Features

- **observer:** nonstop self-healing — retry deps, reconnect rabbitmq, recover panics
- **observer,pnl:** add resilience helpers for nonstop self-healing
- **observer:** per-district projection via OBSERVER_DISTRICT_ID wallet filter
- **observer:** OBSERVER_MODE split (all/ingest/projector) for shared indexer

### 🩹 Fixes

- **observer:** make Postgres optional in ingest mode (tenant-agnostic shared plane)
- **observer:** dedup projector trades by signature+logIndex
- **observer,pnl:** projector idempotency + fail-fast on shared-group misconfig

### ❤️ Thank You

- Krasnikov Maksim

## 2.8.0 (2026-07-14)

### 🚀 Features

- **observer:** price USDC-quoted pools correctly
- **observer:** store per-trade fee breakdown in ClickHouse
- **observer:** forward migration economics to firehose
- **observer:** persist cashback flag and quote mint on new tokens
- **observer:** stamp trades with on-chain block time
- **observer:** decode full pump/pumpswap event tails
- **observer:** activity_hourly + token_migrations ClickHouse rollups
- **core,observer:** PNL pipeline on by default
- **observer:** add ClickHouse PNL aggregates and 1m candles
- **observer:** publish full trade firehose to Dragonfly Streams
- smart build, clea, postinstall. coolify containers guide

### 🩹 Fixes

- **observer:** ClickHouse migration 4 fails with 'Empty query' (stray ; in comment)
- **observer:** persist token to Postgres before publishing token_created
- **observer:** candle prices use the spot price, not the fill price
- **observer:** harden firehose and make candle aggregates deterministic
- **core:** restore PnL accuracy and cut stream/balance throttling
- change public health for go service
- change mocks according to users
- optimistic cache priority changed
- trade engine #1
- observer postgres fix with enum type
- token create form #3
- pumpswap cold parsing with pool address from chain
- go service major fixed #5 (patches)
- go service major fixed #4 (patches)
- go service major fixed #3 (patches)
- go service major fixed #2 (patches)
- go service major fixed
- go service major fixes in-progress
- search fixes with redirect
- fixes rabbit wallet add observer service
- dex-observer postgres changed table name solana-tokens

### 🔥 Performance

- **core:** tame trade-history and tokens pagination ClickHouse cost

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.10 (2026-04-27)

This was a version bump only for @falcon/service-observer to align it with other projects, there were no code changes.

## 2.7.9 (2026-04-10)

### 🩹 Fixes

- change public health for go service ([6477246](https://github.com/oCLABA/monorepo-v-2/commit/6477246))
- change mocks according to users ([4468320](https://github.com/oCLABA/monorepo-v-2/commit/4468320))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.8 (2026-04-10)

### 🩹 Fixes

- optimistic cache priority changed ([793b216](https://github.com/oCLABA/monorepo-v-2/commit/793b216))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.7 (2026-03-24)

### 🩹 Fixes

- trade engine #1 ([#1](https://github.com/oCLABA/monorepo-v-2/issues/1))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.6 (2026-03-22)

### 🩹 Fixes

- observer postgres fix with enum type ([2ae53a6](https://github.com/oCLABA/monorepo-v-2/commit/2ae53a6))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.5 (2026-03-22)

This was a version bump only for @falcon/service-observer to align it with other projects, there were no code changes.

## 2.7.4 (2026-03-19)

### 🩹 Fixes

- token create form #3 ([#3](https://github.com/oCLABA/monorepo-v-2/issues/3))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.3 (2026-03-13)

### 🩹 Fixes

- pumpswap cold parsing with pool address from chain ([249026b](https://github.com/oCLABA/monorepo-v-2/commit/249026b))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.2 (2026-03-12)

### 🩹 Fixes

- go service major fixed #5 (patches) ([#5](https://github.com/oCLABA/monorepo-v-2/issues/5))
- go service major fixed #4 (patches) ([#4](https://github.com/oCLABA/monorepo-v-2/issues/4))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.1 (2026-03-10)

### 🩹 Fixes

- go service major fixed #3 (patches) ([#3](https://github.com/oCLABA/monorepo-v-2/issues/3))
- go service major fixed #2 (patches) ([#2](https://github.com/oCLABA/monorepo-v-2/issues/2))
- go service major fixed ([744e3f6](https://github.com/oCLABA/monorepo-v-2/commit/744e3f6))
- go service major fixes in-progress ([c9cb8dc](https://github.com/oCLABA/monorepo-v-2/commit/c9cb8dc))

### ❤️ Thank You

- Krasnikov Maksim

## 2.7.0 (2026-03-08)

### 🩹 Fixes

- search fixes with redirect ([5d166fa](https://github.com/oCLABA/monorepo-v-2/commit/5d166fa))

### ❤️ Thank You

- Krasnikov Maksim

## 2.6.0 (2026-03-04)

### 🩹 Fixes

- fixes rabbit wallet add observer service ([1f0fffe](https://github.com/oCLABA/monorepo-v-2/commit/1f0fffe))

### ❤️ Thank You

- Krasnikov Maksim

## 2.5.2 (2026-03-02)

This was a version bump only for @falcon/service-observer to align it with other projects, there were no code changes.

## 2.5.1 (2026-02-28)

### 🩹 Fixes

- dex-observer postgres changed table name solana-tokens ([1d9f0ef](https://github.com/oCLABA/monorepo-v-2/commit/1d9f0ef))

### ❤️ Thank You

- Krasnikov Maksim

## 2.5.0 (2026-02-28)

### 🚀 Features

- smart build, clea, postinstall. coolify containers guide ([ca7797e](https://github.com/oCLABA/monorepo-v-2/commit/ca7797e))

### ❤️ Thank You

- Krasnikov Maksim

## 2.4.1 (2026-02-27)

This was a version bump only for falcon-observer to align it with other projects, there were no code changes.

## 2.4.0 (2026-02-27)

### 🚀 Features

- smart build, clea, postinstall. coolify containers guide ([ca7797e](https://github.com/oCLABA/monorepo-v-2/commit/ca7797e))

### ❤️ Thank You

- Krasnikov Maksim

## 2.3.1 (2026-02-27)

This was a version bump only for falcon-observer to align it with other projects, there were no code changes.

## 2.2.40 (2026-02-27)

### 🚀 Features

- nx config and script changer update #3 ([#3](https://github.com/oCLABA/monorepo-v-2/issues/3))
- **falcon-observer:** test independent release ([e4c85b7](https://github.com/oCLABA/monorepo-v-2/commit/e4c85b7))

### ❤️ Thank You

- Krasnikov Maksim

## 2.2.33 (2026-02-27)

This was a version bump only for falcon-observer to align it with other projects, there were no code changes.

## 2.2.32 (2026-02-27)

This was a version bump only for falcon-observer to align it with other projects, there were no code changes.

## 2.2.31 (2026-02-27)

This was a version bump only for falcon-observer to align it with other projects, there were no code changes.

## 2.2.30 (2026-02-27)

### 🩹 Fixes

- check changing versions auto for nx ([e05bb1c](https://github.com/oCLABA/monorepo-v-2/commit/e05bb1c))

### ❤️ Thank You

- Krasnikov Maksim

## 2.2.24 (2026-02-27)

### 🩹 Fixes

- check changing versions auto for nx ([e05bb1c](https://github.com/oCLABA/monorepo-v-2/commit/e05bb1c))

### ❤️ Thank You

- Krasnikov Maksim

## 2.2.23 (2026-02-27)

### 🩹 Fixes

- check changing versions auto for nx ([e05bb1c](https://github.com/oCLABA/monorepo-v-2/commit/e05bb1c))

### ❤️ Thank You

- Krasnikov Maksim

## 2.2.22 (2026-02-27)

This was a version bump only for falcon-observer to align it with other projects, there were no code changes.

## 2.2.21 (2026-02-27)

### 🩹 Fixes

- worker prod build ([3d249fa](https://github.com/oCLABA/monorepo-v-2/commit/3d249fa))

### ❤️ Thank You

- Krasnikov Maksim