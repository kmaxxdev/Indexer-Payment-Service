package clickhouse

import (
	"context"
	"time"

	"go.uber.org/zap"
	"sonar-observer/internal/resilience"
)

// ==========================================
// 1. ТРЕЙДЫ (Trades) - Pump.fun / PumpSwap
// ==========================================

type DbTrade struct {
	Timestamp            time.Time
	Signature            string
	Mint                 string
	Maker                string
	IsBuy                uint8
	SolAmount            float64
	TokenAmount          float64
	Price                float64
	PriceUsd             float64 // НОВОЕ
	MarketCapSol         float64
	MarketCapUsd         float64 // НОВОЕ
	Platform             string
	Pool                 string
	QuoteMint            string // quote mint for AMM trades (WSOL/USDC); "" = native SOL
	VirtualSolReserves   float64
	VirtualTokenReserves float64
	RealSolReserves      float64
	RealTokenReserves    float64
	// Per-trade fee breakdown (raw on-chain units, lamports for SOL markets).
	Fee        uint64 // protocol fee (pumpfun fee / pumpswap protocol_fee)
	CreatorFee uint64 // creator fee (pumpfun creator_fee / pumpswap coin_creator_fee)
	Cashback   uint64 // cashback redirected to trader (pumpfun mayhem; 0 otherwise)
	BuybackFee uint64 // buyback fee component (pumpfun; 0 otherwise)
	IsDelayed  bool   // НОВОЕ (в БД не пишем, нужно только для сокетов)
	// LogIndex is the trade's ordinal position within its transaction's log set.
	// One signature can legitimately carry several distinct trades (a bump =
	// buy+sell in one tx, routers, atomic multi-swaps), so the firehose projector
	// dedups on Signature+LogIndex instead of Signature alone. Transport-only:
	// like IsDelayed it is NOT a ClickHouse column (the trades INSERT lists its
	// columns explicitly) — it only rides the firehose / hot_trades JSON payload.
	LogIndex int
}

type TradeBatcher struct {
	client *Client
	log    *zap.Logger
	ch     chan DbTrade
}

func NewTradeBatcher(client *Client, log *zap.Logger) *TradeBatcher {
	b := &TradeBatcher{
		client: client,
		log:    log,
		ch:     make(chan DbTrade, 10000), // Буфер на 10 000 трейдов
	}
	go b.startLoop()
	return b
}

func (b *TradeBatcher) Push(trade DbTrade) {
	b.ch <- trade
}

// Close закрывает канал и ждёт финального flush. Вызывать при graceful shutdown.
func (b *TradeBatcher) Close() {
	close(b.ch)
}

func (b *TradeBatcher) startLoop() {
	defer resilience.Recover(b.log, "clickhouse.TradeBatcher.startLoop")
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	batch := make([]DbTrade, 0, 5000)

	for {
		select {
		case trade, ok := <-b.ch:
			if !ok {
				b.flush(batch)
				return
			}
			batch = append(batch, trade)

			if len(batch) >= 5000 {
				b.flush(batch)
				batch = make([]DbTrade, 0, 5000)
			}

		case <-ticker.C:
			if len(batch) > 0 {
				b.flush(batch)
				batch = make([]DbTrade, 0, 5000)
			}
		}
	}
}

func (b *TradeBatcher) flush(trades []DbTrade) {
	if len(trades) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	batch, err := b.client.Conn.PrepareBatch(ctx, "INSERT INTO trades (timestamp, signature, mint, maker, is_buy, sol_amount, token_amount, price, price_usd, market_cap_sol, market_cap_usd, platform, pool, quote_mint, virtual_sol_reserves, virtual_token_reserves, real_sol_reserves, real_token_reserves, fee, creator_fee, cashback, buyback_fee)")
	if err != nil {
		b.log.Error("Failed to prepare trades batch", zap.Error(err))
		return
	}

	// СЧЕТЧИКИ ДЛЯ КРАСИВОГО ЛОГА
	var pumpfun, pumpswap, delayed int

	for _, t := range trades {
		// Подсчет статистики
		if t.Platform == "PUMPFUN" {
			pumpfun++
		} else if t.Platform == "PUMPSWAP" {
			pumpswap++
		}
		if t.IsDelayed {
			delayed++
		}

		err := batch.Append(
			t.Timestamp, t.Signature, t.Mint, t.Maker, t.IsBuy,
			t.SolAmount, t.TokenAmount, t.Price, t.PriceUsd, t.MarketCapSol, t.MarketCapUsd,
			t.Platform, t.Pool, t.QuoteMint, t.VirtualSolReserves, t.VirtualTokenReserves,
			t.RealSolReserves, t.RealTokenReserves,
			t.Fee, t.CreatorFee, t.Cashback, t.BuybackFee,
		)
		if err != nil {
			continue
		}
	}

	if err := batch.Send(); err != nil {
		b.log.Error("Failed to send trades batch to ClickHouse", zap.Error(err))
		return
	}

	// КРАСИВЫЙ ИНФОРМАТИВНЫЙ ЛОГ
	b.log.Debug("💾 Flushed trades batch",
		zap.Int("total", len(trades)),
		zap.Int("pumpfun", pumpfun),
		zap.Int("pumpswap", pumpswap),
		zap.Int("delayed", delayed),
	)
}

// ==========================================
// 2. БАЛАНСЫ КОШЕЛЬКОВ (Balances) - Webhooks
// ==========================================

// DbBalance - структура для таблицы balances (ReplacingMergeTree)
type DbBalance struct {
	Wallet    string
	Mint      string // "SOL" для нативного баланса, иначе адрес токена
	Balance   float64
	UpdatedAt time.Time
}

type BalanceBatcher struct {
	client *Client
	log    *zap.Logger
	ch     chan DbBalance
}

// NewBalanceBatcher инициализирует батчер для балансов
func NewBalanceBatcher(client *Client, log *zap.Logger) *BalanceBatcher {
	b := &BalanceBatcher{
		client: client,
		log:    log,
		ch:     make(chan DbBalance, 5000), // Буфер на 5 000 балансов
	}
	go b.startLoop()
	return b
}

func (b *BalanceBatcher) Push(bal DbBalance) {
	b.ch <- bal
}

func (b *BalanceBatcher) Close() {
	close(b.ch)
}

func (b *BalanceBatcher) startLoop() {
	defer resilience.Recover(b.log, "clickhouse.BalanceBatcher.startLoop")
	// Балансы можно сливать в базу чуть реже, чем трейды
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	batch := make([]DbBalance, 0, 1000)

	for {
		select {
		case bal, ok := <-b.ch:
			if !ok {
				b.flush(batch)
				return
			}
			batch = append(batch, bal)

			if len(batch) >= 1000 {
				b.flush(batch)
				batch = make([]DbBalance, 0, 1000)
			}

		case <-ticker.C:
			if len(batch) > 0 {
				b.flush(batch)
				batch = make([]DbBalance, 0, 1000)
			}
		}
	}
}

func (b *BalanceBatcher) flush(balances []DbBalance) {
	if len(balances) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	batch, err := b.client.Conn.PrepareBatch(ctx, "INSERT INTO balances (wallet, mint, balance, updated_at)")
	if err != nil {
		b.log.Error("Failed to prepare balances batch", zap.Error(err))
		return
	}

	for _, bal := range balances {
		err := batch.Append(bal.Wallet, bal.Mint, bal.Balance, bal.UpdatedAt)
		if err != nil {
			continue
		}
	}

	if err := batch.Send(); err != nil {
		b.log.Error("Failed to send balances batch to ClickHouse", zap.Error(err))
		return
	}

	b.log.Debug("💰  Flushed balances to ClickHouse", zap.Int("count", len(balances)))
}
