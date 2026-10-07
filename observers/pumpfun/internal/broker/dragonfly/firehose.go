package dragonfly

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"sonar-observer/internal/resilience"
	"sonar-observer/internal/storage/clickhouse"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// FirehoseConfig controls the full-trade firehose published to Dragonfly Streams.
//
// Unlike the legacy hot_trades pub/sub channel (filtered by token/wallet,
// fire-and-forget), the firehose carries EVERY decoded trade and token
// lifecycle event. Streams give downstream consumers (the PNL service)
// consumer groups, acks and replay of entries missed during restarts.
type FirehoseConfig struct {
	Enabled      bool
	TradesStream string
	EventsStream string
	// MaxLen caps the trades stream approximately (XADD MAXLEN ~). At ~1.6k
	// trades/sec average, 5M entries is roughly a 50-minute replay window and
	// ~3GB of Dragonfly memory (~600B/entry); longer gaps are recovered from
	// ClickHouse by the consumer.
	MaxLen int64
	// EventsMaxLen caps the events stream. Lifecycle events are rare
	// (~hundreds/hour), so a small cap still holds days of replay window.
	EventsMaxLen int64
}

const (
	// Buffer between the hot WS decode loop and the flusher goroutine.
	// Sized for short Dragonfly stalls at peak (~15k tps ≈ 4s of headroom).
	firehoseTradeBufferSize = 65536
	// Events get their own small buffer so a trade flood can never evict
	// rare, high-value lifecycle events (they have no ClickHouse fallback).
	firehoseEventBufferSize = 1024
	firehoseFlushInterval   = 10 * time.Millisecond
	firehoseFlushBatch      = 1000

	defaultTradesMaxLen = 5_000_000
	defaultEventsMaxLen = 100_000
)

type firehoseEntry struct {
	stream string
	data   []byte
}

type firehose struct {
	cfg           FirehoseConfig
	rdb           *redis.Client
	log           *zap.Logger
	tradeCh       chan firehoseEntry
	eventCh       chan firehoseEntry
	droppedTrades atomic.Int64
	droppedEvents atomic.Int64
	wg            sync.WaitGroup
	stop          chan struct{}
}

// EnableFirehose starts the background firehose publisher. Call once right
// after New, before any traffic flows. No-op when cfg.Enabled is false.
func (c *Client) EnableFirehose(cfg FirehoseConfig) {
	if !cfg.Enabled {
		c.log.Info("🚿  Firehose disabled (FIREHOSE_ENABLED=false)")
		return
	}

	// MaxLen <= 0 would silently disable XADD trimming (go-redis only emits
	// MAXLEN when positive) and let the stream grow unbounded — clamp it.
	if cfg.MaxLen <= 0 {
		c.log.Warn("Firehose MaxLen <= 0 would disable trimming, clamping to default",
			zap.Int64("requested", cfg.MaxLen), zap.Int64("default", defaultTradesMaxLen))
		cfg.MaxLen = defaultTradesMaxLen
	}
	if cfg.EventsMaxLen <= 0 {
		c.log.Warn("Firehose EventsMaxLen <= 0 would disable trimming, clamping to default",
			zap.Int64("requested", cfg.EventsMaxLen), zap.Int64("default", defaultEventsMaxLen))
		cfg.EventsMaxLen = defaultEventsMaxLen
	}

	fh := &firehose{
		cfg:     cfg,
		rdb:     c.rdb,
		log:     c.log,
		tradeCh: make(chan firehoseEntry, firehoseTradeBufferSize),
		eventCh: make(chan firehoseEntry, firehoseEventBufferSize),
		stop:    make(chan struct{}),
	}
	c.fh = fh
	fh.wg.Add(1)
	go fh.run()
	c.log.Info("🚿  Firehose enabled",
		zap.String("trades_stream", cfg.TradesStream),
		zap.String("events_stream", cfg.EventsStream),
		zap.Int64("maxlen", cfg.MaxLen),
		zap.Int64("events_maxlen", cfg.EventsMaxLen),
	)
}

// FirehoseTrade enqueues a trade for the firehose stream. Non-blocking: when
// the buffer is full the entry is dropped and counted — trades are batched to
// ClickHouse independently, so consumers reconcile gaps from there. The WS
// decode loop must never stall on Dragonfly.
func (c *Client) FirehoseTrade(trade clickhouse.DbTrade) {
	if c.fh == nil {
		return
	}
	data, err := json.Marshal(trade)
	if err != nil {
		c.log.Error("Failed to marshal trade for firehose", zap.Error(err))
		return
	}
	select {
	case c.fh.tradeCh <- firehoseEntry{stream: c.fh.cfg.TradesStream, data: data}:
	default:
		c.fh.droppedTrades.Add(1)
	}
}

// FirehoseEvent enqueues a token lifecycle event (token_created,
// bonding_complete, migration) for the firehose events stream. Events ride a
// dedicated buffer: they are rare but have no ClickHouse fallback, so they
// must not compete with the trade flood for slots.
func (c *Client) FirehoseEvent(event map[string]interface{}) {
	if c.fh == nil {
		return
	}
	data, err := json.Marshal(event)
	if err != nil {
		c.log.Error("Failed to marshal event for firehose", zap.Error(err))
		return
	}
	select {
	case c.fh.eventCh <- firehoseEntry{stream: c.fh.cfg.EventsStream, data: data}:
	default:
		c.fh.droppedEvents.Add(1)
		c.log.Error("Firehose dropped a lifecycle event (buffer full)")
	}
}

func (f *firehose) maxLenFor(stream string) int64 {
	if stream == f.cfg.EventsStream {
		return f.cfg.EventsMaxLen
	}
	return f.cfg.MaxLen
}

// run batches buffered entries into pipelined XADDs: one round-trip per
// ≤firehoseFlushBatch entries or per flush interval, whichever comes first.
func (f *firehose) run() {
	defer f.wg.Done()
	defer resilience.Recover(f.log, "firehose.run")

	ticker := time.NewTicker(firehoseFlushInterval)
	defer ticker.Stop()
	reportTicker := time.NewTicker(30 * time.Second)
	defer reportTicker.Stop()

	batch := make([]firehoseEntry, 0, firehoseFlushBatch)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pipe := f.rdb.Pipeline()
		for _, e := range batch {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: e.stream,
				MaxLen: f.maxLenFor(e.stream),
				Approx: true,
				Values: map[string]interface{}{"d": e.data},
			})
		}
		_, err := pipe.Exec(ctx)
		if err != nil {
			f.log.Error("Firehose pipeline failed", zap.Error(err), zap.Int("batch", len(batch)))
		}
		batch = batch[:0]
		return err
	}

	for {
		select {
		case e := <-f.tradeCh:
			batch = append(batch, e)
			if len(batch) >= firehoseFlushBatch {
				_ = flush()
			}
		case e := <-f.eventCh:
			batch = append(batch, e)
			if len(batch) >= firehoseFlushBatch {
				_ = flush()
			}
		case <-ticker.C:
			_ = flush()
		case <-reportTicker.C:
			if n := f.droppedTrades.Swap(0); n > 0 {
				f.log.Warn("Firehose dropped trades (buffer full)", zap.Int64("dropped", n))
			}
		case <-f.stop:
			f.drain()
			return
		}
	}
}

// drain empties both buffers on shutdown. Aborts on the first failed flush:
// when Dragonfly is unreachable each attempt burns its full 5s timeout, and a
// full buffer would otherwise block Close() for minutes — the data is
// recoverable from ClickHouse by design, a stuck shutdown is not.
func (f *firehose) drain() {
	batch := make([]firehoseEntry, 0, firehoseFlushBatch)

	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pipe := f.rdb.Pipeline()
		for _, e := range batch {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: e.stream,
				MaxLen: f.maxLenFor(e.stream),
				Approx: true,
				Values: map[string]interface{}{"d": e.data},
			})
		}
		_, err := pipe.Exec(ctx)
		batch = batch[:0]
		return err
	}

	for {
		select {
		case e := <-f.tradeCh:
			batch = append(batch, e)
			if len(batch) >= firehoseFlushBatch {
				if err := flushBatch(); err != nil {
					f.log.Warn("Firehose drain aborted, remaining entries discarded",
						zap.Error(err), zap.Int("remaining", len(f.tradeCh)+len(f.eventCh)))
					return
				}
			}
		case e := <-f.eventCh:
			batch = append(batch, e)
			if len(batch) >= firehoseFlushBatch {
				if err := flushBatch(); err != nil {
					f.log.Warn("Firehose drain aborted, remaining entries discarded",
						zap.Error(err), zap.Int("remaining", len(f.tradeCh)+len(f.eventCh)))
					return
				}
			}
		default:
			if err := flushBatch(); err != nil {
				f.log.Warn("Firehose final flush failed", zap.Error(err))
			}
			return
		}
	}
}

func (f *firehose) close() {
	close(f.stop)
	f.wg.Wait()
}
