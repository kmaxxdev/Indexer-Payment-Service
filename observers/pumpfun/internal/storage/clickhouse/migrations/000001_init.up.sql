-- Squashed ClickHouse baseline (folds former migrations 000001..000006).
-- trades carries its FINAL column set (base + fee tail + quote_mint) and the
-- timestamp minmax skip index inline -- on a fresh table no MATERIALIZE INDEX
-- step is needed. Everything else is verbatim from the original migrations.
-- x-multi-statement splits on every semicolon, so NO semicolon may appear in
-- any comment in this file.

-- 1. Trades (all USD fields + fee breakdown + quote mint) with inline minmax
--    skip index on timestamp (time-window pruning despite mint-first ORDER BY).
CREATE TABLE IF NOT EXISTS trades (
    timestamp DateTime64(3, 'UTC'),
    signature String,
    mint String,
    maker String,
    is_buy UInt8,
    sol_amount Float64,
    token_amount Float64,
    price Float64,
    price_usd Float64,
    market_cap_sol Float64,
    market_cap_usd Float64,
    platform String,
    pool String,
    virtual_sol_reserves Float64,
    virtual_token_reserves Float64,
    real_sol_reserves Float64,
    real_token_reserves Float64,
    fee UInt64 DEFAULT 0,
    creator_fee UInt64 DEFAULT 0,
    cashback UInt64 DEFAULT 0,
    buyback_fee UInt64 DEFAULT 0,
    quote_mint LowCardinality(String) DEFAULT '',
    INDEX trades_ts_minmax timestamp TYPE minmax GRANULARITY 4
) ENGINE = MergeTree()
      ORDER BY (mint, timestamp);

-- 2. Transfers
CREATE TABLE IF NOT EXISTS transfers (
    timestamp DateTime64(3, 'UTC'),
    signature String,
    wallet String,
    mint String,
    amount Float64,
    tx_type String
) ENGINE = MergeTree()
      ORDER BY (wallet, mint, timestamp);

-- 3. Balances
CREATE TABLE IF NOT EXISTS balances (
    wallet String,
    mint String,
    balance Float64,
    updated_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at)
      ORDER BY (wallet, mint);

-- 4. All-time PNL aggregates per (mint, maker) + MV
CREATE TABLE IF NOT EXISTS pnl_agg (
    mint          String,
    maker         String,
    spent_sol     SimpleAggregateFunction(sum, Float64),
    received_sol  SimpleAggregateFunction(sum, Float64),
    tokens_bought SimpleAggregateFunction(sum, Float64),
    tokens_sold   SimpleAggregateFunction(sum, Float64),
    buy_count     SimpleAggregateFunction(sum, UInt64),
    sell_count    SimpleAggregateFunction(sum, UInt64),
    first_ts      SimpleAggregateFunction(min, DateTime64(3, 'UTC')),
    last_ts       SimpleAggregateFunction(max, DateTime64(3, 'UTC'))
) ENGINE = AggregatingMergeTree()
      ORDER BY (mint, maker);

CREATE MATERIALIZED VIEW IF NOT EXISTS pnl_agg_mv TO pnl_agg AS
SELECT
    mint,
    maker,
    sumIf(sol_amount, is_buy = 1)   AS spent_sol,
    sumIf(sol_amount, is_buy = 0)   AS received_sol,
    sumIf(token_amount, is_buy = 1) AS tokens_bought,
    sumIf(token_amount, is_buy = 0) AS tokens_sold,
    countIf(is_buy = 1)             AS buy_count,
    countIf(is_buy = 0)             AS sell_count,
    min(timestamp)                  AS first_ts,
    max(timestamp)                  AS last_ts
FROM trades
GROUP BY mint, maker;

-- 5. 1-minute OHLCV candles per mint + MV (spot price from virtual reserves)
CREATE TABLE IF NOT EXISTS candles_1m (
    mint           String,
    bucket         DateTime('UTC'),
    open           AggregateFunction(argMin, Float64, Tuple(DateTime64(3, 'UTC'), String)),
    high           SimpleAggregateFunction(max, Float64),
    low            SimpleAggregateFunction(min, Float64),
    close          AggregateFunction(argMax, Float64, Tuple(DateTime64(3, 'UTC'), String)),
    volume_sol     SimpleAggregateFunction(sum, Float64),
    volume_tokens  SimpleAggregateFunction(sum, Float64),
    trade_count    SimpleAggregateFunction(sum, UInt64),
    last_price_usd AggregateFunction(argMax, Float64, Tuple(DateTime64(3, 'UTC'), String))
) ENGINE = AggregatingMergeTree()
      ORDER BY (mint, bucket);

CREATE MATERIALIZED VIEW IF NOT EXISTS candles_1m_mv TO candles_1m AS
SELECT
    mint,
    toStartOfMinute(timestamp) AS bucket,
    argMinState(multiIf(virtual_token_reserves > 0, virtual_sol_reserves / virtual_token_reserves, real_token_reserves > 0, real_sol_reserves / real_token_reserves, price), (timestamp, signature)) AS open,
    max(multiIf(virtual_token_reserves > 0, virtual_sol_reserves / virtual_token_reserves, real_token_reserves > 0, real_sol_reserves / real_token_reserves, price))                                 AS high,
    min(multiIf(virtual_token_reserves > 0, virtual_sol_reserves / virtual_token_reserves, real_token_reserves > 0, real_sol_reserves / real_token_reserves, price))                                 AS low,
    argMaxState(multiIf(virtual_token_reserves > 0, virtual_sol_reserves / virtual_token_reserves, real_token_reserves > 0, real_sol_reserves / real_token_reserves, price), (timestamp, signature)) AS close,
    sum(sol_amount)                                  AS volume_sol,
    sum(token_amount)                                AS volume_tokens,
    count()                                          AS trade_count,
    argMaxState(price_usd, (timestamp, signature))   AS last_price_usd
FROM trades
GROUP BY mint, bucket;

-- 6. Hourly platform activity rollup + MV
CREATE TABLE IF NOT EXISTS activity_hourly (
    bucket     DateTime('UTC'),
    platform   LowCardinality(String),
    trades     SimpleAggregateFunction(sum, UInt64),
    volume_sol SimpleAggregateFunction(sum, Float64)
) ENGINE = AggregatingMergeTree()
      ORDER BY (bucket, platform);

CREATE MATERIALIZED VIEW IF NOT EXISTS activity_hourly_mv TO activity_hourly AS
SELECT
    toStartOfHour(timestamp) AS bucket,
    platform,
    toUInt64(count())        AS trades,
    sum(sol_amount)          AS volume_sol
FROM trades
GROUP BY bucket, platform;

-- 7. First post-migration trade per mint + MV
CREATE TABLE IF NOT EXISTS token_migrations (
    mint         String,
    migration_ts SimpleAggregateFunction(min, DateTime64(3, 'UTC'))
) ENGINE = AggregatingMergeTree()
      ORDER BY mint;

CREATE MATERIALIZED VIEW IF NOT EXISTS token_migrations_mv TO token_migrations AS
SELECT
    mint,
    min(timestamp) AS migration_ts
FROM trades
WHERE virtual_sol_reserves = 0
  AND pool != ''
GROUP BY mint;
