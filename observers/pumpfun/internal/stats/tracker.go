package stats

import (
	"context"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"sonar-observer/internal/resilience"
)

type Tracker struct {
	log *zap.Logger
	env string

	// Счетчики за текущий период
	tokensCreated   atomic.Uint64
	curvesCompleted atomic.Uint64
	poolsMigrated   atomic.Uint64
	tradesPumpFun   atomic.Uint64
	tradesPumpSwap  atomic.Uint64

	// Исторические аккумуляторы (24h, 7d, 30d)
	// В реальном проде можно сделать сложные кольцевые буферы,
	// но для логов достаточно хранить общий "All Time" с момента запуска
	totalTokensCreated  atomic.Uint64
	totalTradesPumpSwap atomic.Uint64
}

func NewTracker(log *zap.Logger, env string) *Tracker {
	return &Tracker{
		log: log,
		env: env,
	}
}

// Инкременты (вызываются из парсера O(1))
func (t *Tracker) IncCreated()       { t.tokensCreated.Add(1); t.totalTokensCreated.Add(1) }
func (t *Tracker) IncCurveComplete() { t.curvesCompleted.Add(1) }
func (t *Tracker) IncMigrated()      { t.poolsMigrated.Add(1) }
func (t *Tracker) IncTradePumpFun()  { t.tradesPumpFun.Add(1) }
func (t *Tracker) IncTradePumpSwap() { t.tradesPumpSwap.Add(1); t.totalTradesPumpSwap.Add(1) }

// Запуск планировщиков (Production Mode)
func (t *Tracker) StartReporters(ctx context.Context, getSolPrice func() float64) {
	if t.env != "production" {
		t.log.Info("🛠️  Development mode: Production dry-logs disabled")
		return // В деве нам не нужны эти сухие репорты
	}

	t.log.Info("📈 Production Stats Engine Started")

	// 1. Хартбит (каждые 30 минут)
	go t.runTicker(ctx, 30*time.Minute, func() {
		t.log.Info("💓 [HEARTBEAT] System is fully operational and listening to streams")
	})

	// 2. Цена Соланы (каждый 1 час)
	go t.runTicker(ctx, 1*time.Hour, func() {
		t.log.Info("💲 [ORACLE] Current SOL Price", zap.Float64("usd", getSolPrice()))
	})

	// 3. Трейды (каждые 3 часа)
	go t.runTicker(ctx, 3*time.Hour, func() {
		pf := t.tradesPumpFun.Swap(0) // Читаем и сбрасываем в 0
		ps := t.tradesPumpSwap.Swap(0)
		totalSwap := t.totalTradesPumpSwap.Load()

		t.log.Info("🔄 [TRADES VOLUME | 3H]",
			zap.Uint64("pumpfun", pf),
			zap.Uint64("pumpswap", ps),
			zap.Uint64("total", pf+ps),
			zap.Uint64("all_time_pumpswap", totalSwap),
		)
	})

	// 4. Токены и Миграции (каждые 12 часов)
	go t.runTicker(ctx, 12*time.Hour, func() {
		created := t.tokensCreated.Swap(0)
		completed := t.curvesCompleted.Swap(0)
		migrated := t.poolsMigrated.Swap(0)
		totalCreated := t.totalTokensCreated.Load()

		t.log.Info("🪙 [TOKEN FACTORY | 12H]",
			zap.Uint64("created", created),
			zap.Uint64("curve_completed", completed),
			zap.Uint64("pools_migrated", migrated),
			zap.Uint64("all_time_created", totalCreated),
		)
	})
}

func (t *Tracker) runTicker(ctx context.Context, d time.Duration, fn func()) {
	defer resilience.Recover(t.log, "stats.runTicker")
	ticker := time.NewTicker(d)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn()
		}
	}
}
