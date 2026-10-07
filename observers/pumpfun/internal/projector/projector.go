// Package projector is the per-terminal tenant plane of the shared-indexer
// split. It consumes the shared BUS firehose (fh:trades / fh:events, produced by
// an observer running in ingest or all mode) and projects each entry onto THIS
// terminal's APP dragonfly + tenant Postgres:
//
//   - trades  → wallet:tok fast-balance (executor cache) + hot_trades pub/sub,
//     both gated by the tenant's wallet/token filters.
//   - events  → solana-tokens upsert (create) / migration update on tenant
//     Postgres + hot_trades pub/sub.
//
// The firehose DbTrade already carries a resolved mint, so no pool→mint RPC
// resolver is needed here. Delivery is at-least-once via a consumer group;
// gaps left by a crash are reconciled from ClickHouse by the analytics layer,
// so poison/failed entries are still acked (never redelivered forever).
package projector

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"sonar-observer/internal/broker/dragonfly"
	"sonar-observer/internal/domain/token"
	"sonar-observer/internal/domain/wallet"
	"sonar-observer/internal/resilience"
	"sonar-observer/internal/storage/clickhouse"
	"sonar-observer/internal/storage/postgres"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	readCount    = 1024
	readBlock    = 2 * time.Second
	claimEvery   = 30 * time.Second
	claimMinIdle = 60 * time.Second
	fastBalTTL   = 1 * time.Hour
)

// Config wires the projector to the firehose streams and the consumer group.
type Config struct {
	Group        string // consumer group (namespaces this terminal's copy of the stream)
	TradesStream string // e.g. fh:trades
	EventsStream string // e.g. fh:events
}

// Projector fans the BUS firehose out onto the tenant APP plane + Postgres.
type Projector struct {
	log     *zap.Logger
	busRdb  *redis.Client
	app     *dragonfly.Client
	pg      *postgres.Client
	wallets *wallet.Filter
	tokens  *token.Filter
	cfg     Config
	name    string

	consumed atomic.Int64
	failed   atomic.Int64
}

func New(log *zap.Logger, bus, app *dragonfly.Client, pg *postgres.Client, wallets *wallet.Filter, tokens *token.Filter, cfg Config) *Projector {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "observer-projector-" + strconv.Itoa(os.Getpid())
	}
	return &Projector{
		log:     log,
		busRdb:  bus.Client(),
		app:     app,
		pg:      pg,
		wallets: wallets,
		tokens:  tokens,
		cfg:     cfg,
		name:    hostname,
	}
}

// Start launches the trades and events consumers plus a stats reporter.
func (p *Projector) Start(ctx context.Context) error {
	trades := newConsumer(p.busRdb, p.log, p.cfg.TradesStream, p.cfg.Group, p.name, p.handleTrade)
	trades.onDone = p.recordStats
	if err := trades.start(ctx); err != nil {
		return fmt.Errorf("trades consumer: %w", err)
	}
	events := newConsumer(p.busRdb, p.log, p.cfg.EventsStream, p.cfg.Group, p.name, p.handleEvent)
	events.onDone = p.recordStats
	if err := events.start(ctx); err != nil {
		return fmt.Errorf("events consumer: %w", err)
	}
	go p.statsLoop(ctx)
	p.log.Info("📥  Projector consumers started",
		zap.String("group", p.cfg.Group),
		zap.String("consumer", p.name),
	)
	return nil
}

func (p *Projector) recordStats(consumed, failed int64) {
	if consumed > 0 {
		p.consumed.Add(consumed)
	}
	if failed > 0 {
		p.failed.Add(failed)
	}
}

func (p *Projector) statsLoop(ctx context.Context) {
	defer resilience.Recover(p.log, "projector.statsLoop")
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			consumed := p.consumed.Swap(0)
			failed := p.failed.Swap(0)
			if consumed > 0 || failed > 0 {
				p.log.Info("📊 Projector stats (30s)",
					zap.Int64("consumed", consumed),
					zap.Int64("failed", failed),
					zap.Int("tracking_wallets", p.wallets.Count()),
				)
			}
		}
	}
}

// handleTrade decodes one firehose trade (observer's clickhouse.DbTrade, marshaled
// without json tags → PascalCase keys) and applies the tenant side-effects.
func (p *Projector) handleTrade(data []byte) error {
	var t clickhouse.DbTrade
	if err := json.Unmarshal(data, &t); err != nil {
		return err
	}
	if t.Mint == "" || t.Maker == "" {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Idempotency across at-least-once redelivery. The firehose consumer can
	// redeliver an entry (crash before XAck → XAutoClaim reclaim), and this
	// handler's side-effects are NON-idempotent: wallet:tok is an IncrByFloat
	// and hot_trades feeds core's incremental token:vol/pnl counters. A
	// redelivered trade must be skipped or it OVER-counts the executor's
	// fast-balance → oversell / failed RUG-exit.
	//
	// Key on Signature+LogIndex, NOT Signature alone: one transaction can emit
	// several DISTINCT trades that all carry the same signature (a bump =
	// buy+sell in one tx, routers, atomic multi-swaps — the producer loops every
	// "Program data:" log and firehoses each). LogIndex is the trade's position
	// in that log set, assigned by the producer and carried in the firehose
	// payload, so it is stable across redelivery yet unique per trade: every
	// trade of a multi-trade tx projects exactly once, matching all-mode. Keying
	// on signature alone dropped trades 2..N — over-counting a bump's buy while
	// dropping its sell → the exact oversell this dedup exists to prevent.
	//
	// TTL matches the wallet:tok cache life (beyond it the cache has expired, so
	// a late re-apply lands on a zero base and is harmless). SetNX BEFORE the
	// increment: a crash in the tiny gap risks at most an UNDER-count (safe: the
	// rebase corrects it), never the dangerous over-count.
	if t.Signature != "" {
		seenKey := fmt.Sprintf("projector:seen:%s:%d", t.Signature, t.LogIndex)
		seen, err := p.app.Client().SetNX(ctx, seenKey, 1, fastBalTTL).Result()
		if err == nil && !seen {
			return nil // already projected this trade
		}
		// On a redis error, fall through and process (prefer a rare double vs a drop).
	}

	// wallet:tok fast-balance cache — only for our tracked wallets.
	if p.wallets.Contains(t.Maker) {
		tokenDelta := t.TokenAmount
		if t.IsBuy == 0 {
			tokenDelta = -tokenDelta
		}
		p.updateFastBalance(ctx, t.Maker, t.Mint, tokenDelta)
	}

	// hot_trades pub/sub — for tracked tokens OR tracked wallets.
	if p.tokens.Contains(t.Mint) || p.wallets.Contains(t.Maker) {
		p.app.PublishTrade(ctx, t)
	}
	return nil
}

// updateFastBalance mirrors ws.Client.updateFastBalance: bump the executor's
// per-wallet token cache on the APP dragonfly with a 1h TTL.
func (p *Projector) updateFastBalance(ctx context.Context, walletAddr, mint string, tokenDelta float64) {
	key := fmt.Sprintf("wallet:tok:%s:%s", walletAddr, mint)
	rdb := p.app.Client()
	if err := rdb.IncrByFloat(ctx, key, tokenDelta).Err(); err == nil {
		rdb.Expire(ctx, key, fastBalTTL)
	}
}

// handleEvent decodes one firehose lifecycle event (lowercase-keyed JSON map)
// and applies the tenant Postgres write + hot_trades re-publish. The create
// event carries the FULL token metadata (enriched by the producer) so the
// SaveNewToken write can be reconstructed here.
func (p *Projector) handleEvent(data []byte) error {
	var raw map[string]interface{}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	evtType, _ := raw["event"].(string)
	mint, _ := raw["mint"].(string)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	switch evtType {
	case "token_created":
		if mint != "" {
			name, _ := raw["name"].(string)
			symbol, _ := raw["symbol"].(string)
			creator, _ := raw["creator"].(string)
			uri, _ := raw["uri"].(string)
			standard, _ := raw["standard"].(string)
			quoteMint, _ := raw["quoteMint"].(string)
			genesisTx, _ := raw["signature"].(string)
			isMayhem, _ := raw["isMayhem"].(bool)
			isCashback, _ := raw["isCashback"].(bool)
			if standard == "" {
				standard = "LEGACY"
			}
			// Idempotent: SaveNewToken is ON CONFLICT (mint) DO UPDATE.
			if err := p.pg.SaveNewToken(ctx, mint, name, symbol, creator, genesisTx, standard, isMayhem, isCashback, uri, quoteMint); err != nil {
				p.log.Error("projector: SaveNewToken failed", zap.Error(err), zap.String("mint", mint))
			}
		}
	case "migration":
		pool, _ := raw["pool"].(string)
		if mint != "" && pool != "" {
			if err := p.pg.UpdateTokenMigration(ctx, mint, pool); err != nil {
				p.log.Error("projector: UpdateTokenMigration failed", zap.Error(err), zap.String("mint", mint))
			}
		}
	}

	// Re-publish every lifecycle event (created / bonding_complete / migration)
	// onto the tenant hot_trades channel so the frontend reacts identically.
	p.app.PublishEvent(ctx, raw)
	return nil
}

// ─────────────────────────────────────────────────────────────────────────────
// consumer: XReadGroup + XAutoClaim over one firehose stream. Modeled on the
// pnl ingest consumer; trimmed to zap logging (observer has no Prometheus).
// ─────────────────────────────────────────────────────────────────────────────

type handler func(data []byte) error

type consumer struct {
	rdb    *redis.Client
	log    *zap.Logger
	stream string
	group  string
	name   string
	handle handler
	onDone func(consumed, failed int64)
}

func newConsumer(rdb *redis.Client, log *zap.Logger, stream, group, name string, h handler) *consumer {
	return &consumer{
		rdb:    rdb,
		log:    log.With(zap.String("stream", stream), zap.String("group", group)),
		stream: stream,
		group:  group,
		name:   name,
		handle: h,
	}
}

func (c *consumer) start(ctx context.Context) error {
	// Retry ensureGroup forever (every 10s): a transient BUS outage at boot must
	// NOT crash the projector — it stays up and keeps trying until the stream +
	// consumer group can be created. Only ctx cancellation ends the retry.
	if ok := resilience.DoForever(ctx, c.log, "projector.ensureGroup:"+c.stream, c.ensureGroup); !ok {
		return nil // ctx cancelled during retries — clean shutdown
	}
	go c.readLoop(ctx)
	go c.claimLoop(ctx)
	return nil
}

// ensureGroup creates the consumer group at the stream tail ("$"), creating the
// stream too if the producer has not published yet (MKSTREAM).
func (c *consumer) ensureGroup(ctx context.Context) error {
	err := c.rdb.XGroupCreateMkStream(ctx, c.stream, c.group, "$").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func isNoGroup(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}

func (c *consumer) recoverGroup(ctx context.Context) {
	c.log.Warn("Stream or consumer group vanished, recreating", zap.String("consumer", c.name))
	if err := c.ensureGroup(ctx); err != nil && ctx.Err() == nil {
		c.log.Error("Failed to recreate consumer group", zap.Error(err))
	}
}

func (c *consumer) readLoop(ctx context.Context) {
	defer resilience.Recover(c.log, "projector.readLoop")
	for {
		if ctx.Err() != nil {
			return
		}

		res, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.group,
			Consumer: c.name,
			Streams:  []string{c.stream, ">"},
			Count:    readCount,
			Block:    readBlock,
		}).Result()
		if err != nil {
			if err == redis.Nil || ctx.Err() != nil {
				continue
			}
			c.log.Error("XREADGROUP failed", zap.Error(err))
			if isNoGroup(err) {
				c.recoverGroup(ctx)
			}
			time.Sleep(time.Second)
			continue
		}

		for _, stream := range res {
			c.processMessages(ctx, stream.Messages)
		}
	}
}

// claimLoop adopts pending entries from dead consumers so a crash never strands
// unacked messages.
func (c *consumer) claimLoop(ctx context.Context) {
	defer resilience.Recover(c.log, "projector.claimLoop")
	ticker := time.NewTicker(claimEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			start := "0-0"
			for {
				msgs, next, err := c.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
					Stream:   c.stream,
					Group:    c.group,
					Consumer: c.name,
					MinIdle:  claimMinIdle,
					Start:    start,
					Count:    readCount,
				}).Result()
				if err != nil {
					if ctx.Err() == nil {
						c.log.Error("XAUTOCLAIM failed", zap.Error(err))
						if isNoGroup(err) {
							c.recoverGroup(ctx)
						}
					}
					break
				}
				c.processMessages(ctx, msgs)
				if next == "0-0" || len(msgs) == 0 {
					break
				}
				start = next
			}
		}
	}
}

// safeHandle runs the per-message handler (handleTrade / handleEvent) with panic
// recovery: a panic on ONE malformed firehose entry is logged + converted to an
// error (counted as failed + acked) instead of crashing the whole projector.
func (c *consumer) safeHandle(data []byte) (err error) {
	defer func() {
		if r := recover(); r != nil {
			c.log.Error("Recovered from panic in projector handler",
				zap.Any("panic", r))
			err = fmt.Errorf("panic in handler: %v", r)
		}
	}()
	return c.handle(data)
}

func (c *consumer) processMessages(ctx context.Context, msgs []redis.XMessage) {
	if len(msgs) == 0 {
		return
	}

	ids := make([]string, 0, len(msgs))
	var consumed, failed int64
	for _, msg := range msgs {
		ids = append(ids, msg.ID)

		raw, ok := msg.Values["d"]
		if !ok {
			failed++
			continue
		}
		data, ok := raw.(string)
		if !ok {
			failed++
			continue
		}
		if err := c.safeHandle([]byte(data)); err != nil {
			failed++
			continue
		}
		consumed++
	}
	if c.onDone != nil {
		c.onDone(consumed, failed)
	}

	// Ack everything we saw: poison entries must not clog the PEL, and gaps are
	// reconciled from ClickHouse rather than via redelivery.
	if err := c.rdb.XAck(ctx, c.stream, c.group, ids...).Err(); err != nil && ctx.Err() == nil {
		c.log.Error("XACK failed", zap.Error(err), zap.Int("count", len(ids)))
	}
}
