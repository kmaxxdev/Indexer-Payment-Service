package ws

import (
	"context"
	"encoding/base64"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sonar-observer/internal/broker/dragonfly"
	"sonar-observer/internal/domain/token"
	"sonar-observer/internal/domain/wallet"
	"sonar-observer/internal/parser"
	"sonar-observer/internal/resilience"
	"sonar-observer/internal/stats"
	"sonar-observer/internal/storage/clickhouse"
	"sonar-observer/internal/storage/postgres"

	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/gagliardetto/solana-go/rpc/ws"
	"go.uber.org/zap"
)

type TokenMeta struct {
	Decimals int
	Supply   uint64
	Standard string
	Platform string
}

type Client struct {
	log            *zap.Logger
	batcher        *clickhouse.TradeBatcher
	balanceBatcher *clickhouse.BalanceBatcher
	df             *dragonfly.Client
	tokens         *token.Filter
	wallets        *wallet.Filter
	pg             *postgres.Client
	resolver       *PoolResolver
	tracker        *stats.Tracker
	rpcEndpoint    string
	wsEndpoint     string

	// tenantProjection gates the per-terminal APP side-effects (hot_trades
	// publish, wallet:tok fast-balance, solana-tokens Postgres writes). When
	// false (OBSERVER_MODE=ingest) the client stays a pure market-data producer:
	// tradeBatcher→ClickHouse and firehose→BUS only. "all" passes true, keeping
	// today's behavior; a separate projector owns the tenant side-effects at N>1.
	tenantProjection bool

	// dedup отсеивает переигранные после реконнекта сигнатуры до батча/паблиша.
	dedup        *SeenSignatures
	dedupDropped atomic.Uint64

	priceMu  sync.RWMutex
	solPrice float64

	poolCache sync.Map

	metaMu    sync.RWMutex
	tokenMeta map[string]TokenMeta
	metaGCAt  time.Time
}

func New(ctx context.Context, endpoint string, log *zap.Logger, batcher *clickhouse.TradeBatcher, balanceBatcher *clickhouse.BalanceBatcher, df *dragonfly.Client, tokens *token.Filter, wallets *wallet.Filter, pg *postgres.Client, tracker *stats.Tracker, defaultSolPrice float64, tenantProjection bool) (*Client, error) {
	startPrice, err := df.GetSolPrice(ctx)
	if err != nil || startPrice <= 0 {
		startPrice = defaultSolPrice
	}

	c := &Client{
		log:              log,
		batcher:          batcher,
		balanceBatcher:   balanceBatcher,
		df:               df,
		tokens:           tokens,
		wallets:          wallets,
		pg:               pg,
		tracker:          tracker,
		wsEndpoint:       endpoint,
		rpcEndpoint:      strings.Replace(endpoint, "wss://", "https://", 1),
		solPrice:         startPrice,
		tokenMeta:        make(map[string]TokenMeta),
		metaGCAt:         time.Now(),
		tenantProjection: tenantProjection,
	}

	c.resolver = NewPoolResolver(c.rpcEndpoint, log, c.finalizeResolvedTrade, c.resolveMintFromPool)
	c.resolver.Start(ctx)

	c.dedup = NewSeenSignatures(log)
	c.dedup.Start(ctx)

	go c.syncPriceWorker(ctx)
	go c.dedupStatsWorker(ctx)

	return c, nil
}

// dedupStatsWorker раз в 30с логирует число отсеянных дубликатов сигнатур.
// Ненулевые значения = WS реально переигрывает логи после реконнекта.
func (c *Client) dedupStatsWorker(ctx context.Context) {
	defer resilience.Recover(c.log, "ws.dedupStatsWorker")
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if dropped := c.dedupDropped.Swap(0); dropped > 0 {
				c.log.Info("🔁 Dedup dropped duplicate signatures (30s)",
					zap.Uint64("duplicates", dropped),
				)
			}
		}
	}
}

func (c *Client) setTokenMeta(mint string, meta TokenMeta) {
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	c.tokenMeta[mint] = meta

	// GC: раз в 6 часов сбрасываем кэш метаданных.
	// Токены будут пересозданы из дефолтных значений (Decimals=6, Supply=1B).
	// Это предотвращает бесконечный рост map при ~1000 create'ах в час.
	if time.Since(c.metaGCAt) > 6*time.Hour {
		fresh := make(map[string]TokenMeta, 1000)
		fresh[mint] = meta // Сохраняем текущий
		c.tokenMeta = fresh
		c.metaGCAt = time.Now()
	}
}

func (c *Client) getTokenMeta(mint string) TokenMeta {
	c.metaMu.RLock()
	defer c.metaMu.RUnlock()
	if meta, ok := c.tokenMeta[mint]; ok {
		return meta
	}
	return TokenMeta{
		Decimals: 6,
		Supply:   1_000_000_000_000_000,
		Standard: "LEGACY",
	}
}

func (c *Client) getSolPrice() float64 {
	c.priceMu.RLock()
	defer c.priceMu.RUnlock()
	return c.solPrice
}

func (c *Client) syncPriceWorker(ctx context.Context) {
	defer resilience.Recover(c.log, "ws.syncPriceWorker")
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if price, err := c.df.GetSolPrice(ctx); err == nil && price > 0 {
				c.priceMu.Lock()
				c.solPrice = price
				c.priceMu.Unlock()
			}
		}
	}
}

func (c *Client) resolveMintFromPool(poolAddress string) string {
	if val, ok := c.poolCache.Load(poolAddress); ok {
		return val.(string)
	}
	// Shared ingest runs without a tenant Postgres (pg == nil): the DB fallback
	// is unavailable, so resolution falls through to the on-chain RPC path.
	if c.pg == nil {
		return "unknown_mint"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	mint, err := c.pg.GetMintByPool(ctx, poolAddress)
	if err != nil || mint == "" {
		return "unknown_mint"
	}

	c.poolCache.Store(poolAddress, mint)
	return mint
}

// 🚀 НОВЫЙ БРОНЕБОЙНЫЙ МЕНЕДЖЕР СОЕДИНЕНИЙ 🚀
func (c *Client) SubscribeStarts(ctx context.Context) error {
	pumpFunID := solana.MustPublicKeyFromBase58("6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P")
	pumpSwapID := solana.MustPublicKeyFromBase58("pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA")

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			err := c.connectAndListen(ctx, pumpFunID, pumpSwapID)
			if ctx.Err() != nil {
				return // Graceful shutdown — не реконнектимся
			}
			if err != nil {
				c.log.Error("WebSocket disconnected, reconnecting from scratch...", zap.Error(err))
			}

			// Ждём секунду, но слушаем контекст
			select {
			case <-ctx.Done():
				return
			case <-time.After(1 * time.Second):
			}
		}
	}()
	return nil
}

func (c *Client) connectAndListen(ctx context.Context, pumpFunID, pumpSwapID solana.PublicKey) error {
	c.log.Info("🌐 Establishing fresh WebSocket connection...")
	client, err := ws.Connect(ctx, c.wsEndpoint)
	if err != nil {
		return err
	}
	defer client.Close()

	subPump, err := client.LogsSubscribeMentions(pumpFunID, rpc.CommitmentProcessed)
	if err != nil {
		return fmt.Errorf("pumpfun sub failed: %w", err)
	}
	defer subPump.Unsubscribe()
	c.log.Info("🔥 Subscribed to Pump.fun")

	subSwap, err := client.LogsSubscribeMentions(pumpSwapID, rpc.CommitmentProcessed)
	if err != nil {
		return fmt.Errorf("pumpswap sub failed: %w", err)
	}
	defer subSwap.Unsubscribe()
	c.log.Info("🔥 Subscribed to PumpSwap")

	errChan := make(chan error, 2)

	// Читаем PumpFun
	go func() {
		defer resilience.Recover(c.log, "ws.readPumpFun")
		for {
			out, err := subPump.Recv(ctx)
			if err != nil {
				errChan <- err
				return
			}
			if out.Value.Err == nil && len(out.Value.Logs) > 0 {
				c.processLogs(out.Value.Logs, out.Value.Signature.String())
			}
		}
	}()

	// Читаем PumpSwap
	go func() {
		defer resilience.Recover(c.log, "ws.readPumpSwap")
		for {
			out, err := subSwap.Recv(ctx)
			if err != nil {
				errChan <- err
				return
			}
			if out.Value.Err == nil && len(out.Value.Logs) > 0 {
				c.processLogs(out.Value.Logs, out.Value.Signature.String())
			}
		}
	}()

	// Ждем, пока кто-то не упадет (EOF или обрыв)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errChan:
		return err
	}
}

// onChainTime converts an event's unix-seconds block time to time.Time,
// falling back to wall-clock when the event carries no/invalid timestamp.
// Used for the stored trade row so candle bucketing follows chain time, while
// observe-time is kept for isDelayed and the resolver TTL.
func onChainTime(sec int64) time.Time {
	if sec <= 0 {
		return time.Now()
	}
	return time.Unix(sec, 0)
}

func (c *Client) processLogs(logs []string, signature string) {
	// DEDUP: единая точка отсечения переигранных сигнатур. Стоит ДО любого
	// batcher.Push / df.Publish, поэтому защищает разом оба пути — прямой
	// батч PumpFun-трейда и очередь резолвера PumpSwap (она наполняется
	// только отсюда). Дубликат не ошибка: тихо считаем и выходим.
	if c.dedup.Seen(signature) {
		c.dedupDropped.Add(1)
		c.log.Debug("🔁 Skipping replayed signature", zap.String("sig", signature))
		return
	}

	currentUsdPrice := c.getSolPrice()

	for i, logMsg := range logs {
		// Per-line panic guard: a single malformed log line must NOT kill the WS
		// reader goroutine (that would leave the socket half-read until the next
		// disconnect). processLogLine recovers, logs, and moves to the next line.
		c.processLogLine(i, logMsg, signature, currentUsdPrice)
	}
}

// processLogLine decodes and applies ONE "Program data:" log line. Split out of
// processLogs so it can be wrapped in a panic guard: continue → return, both
// simply skip to the next line.
func (c *Client) processLogLine(i int, logMsg, signature string, currentUsdPrice float64) {
	defer resilience.Recover(c.log, "ws.processLogLine")

	if strings.HasPrefix(logMsg, "Program data: ") {
		b64Data := strings.TrimPrefix(logMsg, "Program data: ")
		data, err := base64.StdEncoding.DecodeString(b64Data)
		if err != nil || len(data) < 8 {
			return
		}
		discriminator := data[:8]

		// --- PUMP.FUN TRADE ---
		if isTradeEvent(discriminator) {
			trade, err := parser.DecodeTradeEvent(data)
			if err != nil {
				return
			}

			c.tracker.IncTradePumpFun()
			mintStr := trade.Mint.String()
			makerStr := trade.User.String()
			meta := c.getTokenMeta(mintStr)

			sol, tokens, price, marketCapSol := CalculateMetrics(
				trade.SolAmount, trade.TokenAmount,
				trade.VirtualSolReserves, trade.VirtualTokenReserves,
				meta.Supply, meta.Decimals,
			)

			var isBuy uint8 = 0
			if trade.IsBuy {
				isBuy = 1
			}

			tradeDb := clickhouse.DbTrade{
				Timestamp:            onChainTime(trade.Timestamp),
				Signature:            signature,
				Mint:                 mintStr,
				Maker:                makerStr,
				IsBuy:                isBuy,
				SolAmount:            sol,
				TokenAmount:          tokens,
				Price:                price,
				PriceUsd:             price * currentUsdPrice,
				MarketCapSol:         marketCapSol,
				MarketCapUsd:         marketCapSol * currentUsdPrice,
				Platform:             "PUMPFUN",
				Pool:                 "bonding_curve",
				VirtualSolReserves:   float64(trade.VirtualSolReserves) / 1e9,
				VirtualTokenReserves: float64(trade.VirtualTokenReserves) / math.Pow10(meta.Decimals),
				RealSolReserves:      float64(trade.RealSolReserves) / 1e9,
				RealTokenReserves:    float64(trade.RealTokenReserves) / math.Pow10(meta.Decimals),
				Fee:                  trade.Fee,
				CreatorFee:           trade.CreatorFee,
				Cashback:             trade.Cashback,
				BuybackFee:           trade.BuybackFee,
				IsDelayed:            false,
				// Position in this tx's log set — disambiguates a bump's
				// buy+sell (both carry `signature`) for the projector's dedup.
				LogIndex: i,
			}

			// --- МГНОВЕННЫЙ КЭШ ДЛЯ RUST EXECUTOR ---
			if c.tenantProjection {
				tokenDelta := tokens
				if isBuy == 0 {
					tokenDelta = -tokens
				}
				c.updateFastBalance(makerStr, mintStr, tokenDelta)
			}
			// ---------------------------------------------------

			c.batcher.Push(tradeDb)
			// Firehose: every trade, unfiltered (PNL service consumer).
			c.df.FirehoseTrade(tradeDb)
			if c.tenantProjection && (c.tokens.Contains(mintStr) || c.wallets.Contains(makerStr)) {
				c.df.PublishTrade(context.Background(), tradeDb)
			}

			// --- CREATE EVENT ---
		} else if isCreateEvent(discriminator) {
			create, err := parser.DecodeCreateEvent(data)
			if err != nil {
				return
			}

			c.tracker.IncCreated()
			mintStr := create.Mint.String()
			creatorStr := create.Creator.String()

			standard := "LEGACY"
			if create.TokenProgram.String() == "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb" {
				standard = "TOKEN2022"
			}

			c.setTokenMeta(mintStr, TokenMeta{
				Decimals: 6,
				Supply:   create.TokenTotalSupply,
				Standard: standard,
				Platform: "PUMPFUN",
			})

			// ★ ВЕРНУЛИ ЛОГ — без него не видно, что Create'ы приходят
			c.log.Info("🚀 NEW TOKEN",
				zap.String("mint", mintStr),
				zap.String("name", create.Name),
				zap.String("symbol", create.Symbol),
				zap.String("creator", creatorStr[:12]),
				zap.String("standard", standard),
			)

			// ДОБАВЛЕННЫЙ БЛОК: Отправляем ивент в WS для фронта!
			createdEvt := map[string]interface{}{
				"event":     "token_created",
				"mint":      mintStr,
				"signature": signature,
				"timestamp": time.Now().UnixMilli(),
			}

			// Postgres ДО публикации ивента: token_created триггерит
			// немедленный GET /view на фронте, и если строка ещё DRAFT —
			// терминал получает пустую мету. Горутина не блокирует
			// горячий цикл декодирования; порядок save → publish
			// гарантирован внутри неё (publish даже при ошибке PG —
			// фронт ретраит isDraft как страховку).
			// quoteMint только у не-SOL (USDC) пар; для SOL остаётся пустым.
			quoteMintStr := ""
			if !create.QuoteMint.IsZero() {
				quoteMintStr = create.QuoteMint.String()
			}

			// The firehose copy carries the FULL create metadata (name,
			// symbol, creator, uri, standard, quoteMint, flags) so a
			// downstream projector can reconstruct the SaveNewToken write on
			// the tenant Postgres. The lean createdEvt above is kept for
			// hot_trades to preserve the exact frontend payload at N=1.
			firehoseCreatedEvt := map[string]interface{}{
				"event":      "token_created",
				"mint":       mintStr,
				"signature":  signature,
				"timestamp":  createdEvt["timestamp"],
				"name":       create.Name,
				"symbol":     create.Symbol,
				"creator":    creatorStr,
				"uri":        create.Uri,
				"standard":   standard,
				"quoteMint":  quoteMintStr,
				"isMayhem":   create.IsMayhemMode,
				"isCashback": create.IsCashbackEnabled,
			}

			go func(m, n, s, cCreator, uri, std, quoteMint string, isMayhem, isCashback bool) {
				defer resilience.Recover(c.log, "ws.saveNewToken")
				if c.tenantProjection {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if err := c.pg.SaveNewToken(ctx, m, n, s, cCreator, signature, std, isMayhem, isCashback, uri, quoteMint); err != nil {
						c.log.Error("Failed to save token to Postgres", zap.Error(err))
					}
					c.df.PublishEvent(context.Background(), createdEvt)
				}
				c.df.FirehoseEvent(firehoseCreatedEvt)
			}(mintStr, create.Name, create.Symbol, creatorStr, create.Uri, standard, quoteMintStr, create.IsMayhemMode, create.IsCashbackEnabled)

			// --- COMPLETE EVENT ---
		} else if isCompleteEvent(discriminator) {
			comp, err := parser.DecodeCompleteEvent(data)
			if err == nil {
				c.tracker.IncCurveComplete()
				mintStr := comp.Mint.String()
				c.log.Info("🎉 BONDING CURVE COMPLETE", zap.String("mint", mintStr))

				// Дропаем событие в hot_trades — фронт подхватит
				completeEvt := map[string]interface{}{
					"event":     "bonding_complete",
					"mint":      mintStr,
					"signature": signature,
					"timestamp": time.Now().UnixMilli(),
				}
				if c.tenantProjection {
					c.df.PublishEvent(context.Background(), completeEvt)
				}
				c.df.FirehoseEvent(completeEvt)
			}

			// --- MIGRATION EVENT ---
		} else if isMigrationEvent(discriminator) {
			mig, err := parser.DecodeMigrationEvent(data)
			if err == nil {
				c.tracker.IncMigrated()
				poolStr := mig.Pool.String()
				mintStr := mig.Mint.String()

				// 1. Кэшируем pool → mint для быстрого резолва трейдов
				c.poolCache.Store(poolStr, mintStr)

				// 2. Обновляем tokenMeta в RAM: Platform → PUMPSWAP
				//    Это нужно чтобы finalizeResolvedTrade использовал правильные decimals/supply
				//    для трейдов, которые прилетят сразу после миграции.
				if meta := c.getTokenMeta(mintStr); meta.Platform == "PUMPFUN" {
					meta.Platform = "PUMPSWAP"
					c.setTokenMeta(mintStr, meta)
				}

				// 3. Прогреваем пул в resolver'е (RPC getMultipleAccounts через 1.5с)
				c.resolver.PrewarmPool(poolStr)

				// 4. Сбрасываем старую цену из Dragonfly (tenant APP key)
				if c.tenantProjection {
					go c.df.Client().Del(context.Background(), "token:price:"+mintStr)
				}

				c.log.Info("🌊 MIGRATION",
					zap.String("mint", mintStr),
					zap.String("pool", poolStr[:12]),
				)

				// 5. Обновляем Postgres: status=MIGRATED, platform=PUMPSWAP, poolAddress
				if c.tenantProjection {
					go func(mint, pool string) {
						defer resilience.Recover(c.log, "ws.updateTokenMigration")
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancel()
						if err := c.pg.UpdateTokenMigration(ctx, mint, pool); err != nil {
							c.log.Error("Failed to update token migration",
								zap.Error(err), zap.String("mint", mint), zap.String("pool", pool))
						}
					}(mintStr, poolStr)
				}

				// 6. Дропаем событие в hot_trades
				migrationEvt := map[string]interface{}{
					"event":     "migration",
					"mint":      mintStr,
					"pool":      poolStr,
					"signature": signature,
					"timestamp": time.Now().UnixMilli(),
					// migration economics (decoded but previously unused):
					"mint_amount":        mig.MintAmount,
					"seed_sol_amount":    mig.SolAmount,
					"pool_migration_fee": mig.PoolMigrationFee,
				}
				if c.tenantProjection {
					c.df.PublishEvent(context.Background(), migrationEvt)
				}
				c.df.FirehoseEvent(migrationEvt)
			}

			// --- PUMPSWAP BUY ---
		} else if isPumpSwapBuyEvent(discriminator) {
			buy, err := parser.DecodePumpSwapBuy(data)
			if err != nil {
				return
			}
			c.tracker.IncTradePumpSwap()
			c.resolver.ResolveOrQueue(UnresolvedTrade{
				Timestamp:      time.Now(),
				OnChainTime:    onChainTime(buy.Timestamp),
				Signature:      signature,
				Maker:          buy.User.String(),
				Pool:           buy.Pool.String(),
				IsSwapBuy:      true,
				BaseAmount:     buy.BaseAmountOut,
				QuoteAmount:    buy.QuoteAmountIn,
				BaseReserves:   buy.PoolBaseTokenReserves,
				QuoteReserves:  buy.PoolQuoteTokenReserves,
				ProtocolFee:    buy.ProtocolFee,
				CoinCreatorFee: buy.CoinCreatorFee,
				LogIndex:       i,
			})

			// --- PUMPSWAP SELL ---
		} else if isPumpSwapSellEvent(discriminator) {
			sell, err := parser.DecodePumpSwapSell(data)
			if err != nil {
				return
			}
			c.tracker.IncTradePumpSwap()
			c.resolver.ResolveOrQueue(UnresolvedTrade{
				Timestamp:      time.Now(),
				OnChainTime:    onChainTime(sell.Timestamp),
				Signature:      signature,
				Maker:          sell.User.String(),
				Pool:           sell.Pool.String(),
				IsSwapBuy:      false,
				BaseAmount:     sell.BaseAmountIn,
				QuoteAmount:    sell.QuoteAmountOut,
				BaseReserves:   sell.PoolBaseTokenReserves,
				QuoteReserves:  sell.PoolQuoteTokenReserves,
				ProtocolFee:    sell.ProtocolFee,
				CoinCreatorFee: sell.CoinCreatorFee,
				LogIndex:       i,
			})
		}
	}
}

func (c *Client) finalizeResolvedTrade(t UnresolvedTrade, info PoolInfo) {
	currentUsdPrice := c.getSolPrice()
	meta := c.getTokenMeta(info.Mint)

	var rawSol, rawTokens, rawSolReserves, rawTokenReserves uint64
	var isBuy uint8

	if info.QuoteIsBase {
		rawSol = t.BaseAmount
		rawTokens = t.QuoteAmount
		rawSolReserves = t.BaseReserves
		rawTokenReserves = t.QuoteReserves
		if t.IsSwapBuy {
			isBuy = 0
		} else {
			isBuy = 1
		}
	} else {
		rawSol = t.QuoteAmount
		rawTokens = t.BaseAmount
		rawSolReserves = t.QuoteReserves
		rawTokenReserves = t.BaseReserves
		if t.IsSwapBuy {
			isBuy = 1
		} else {
			isBuy = 0
		}
	}

	// USDC-quoted pool: the quote side (rawSol / rawSolReserves) is in USDC
	// (1e6, ~$1), not lamports. Convert to SOL-equivalent lamports at the
	// current SOL/USD price so the SOL-denominated columns and price_usd come
	// out correct and consistent with WSOL pools.
	if info.QuoteIsUsd && currentUsdPrice > 0 {
		rawSol = uint64(float64(rawSol) * 1000.0 / currentUsdPrice)
		rawSolReserves = uint64(float64(rawSolReserves) * 1000.0 / currentUsdPrice)
	}

	sol, tokens, price, marketCapSol := CalculateMetrics(
		rawSol, rawTokens,
		rawSolReserves, rawTokenReserves,
		meta.Supply, meta.Decimals,
	)

	isDelayed := time.Since(t.Timestamp) > 100*time.Millisecond

	// Stored row uses chain time; observe-time (t.Timestamp) stays for isDelayed.
	storedTime := t.OnChainTime
	if storedTime.IsZero() {
		storedTime = t.Timestamp
	}

	tradeDb := clickhouse.DbTrade{
		Timestamp:            storedTime,
		Signature:            t.Signature,
		Mint:                 info.Mint,
		Maker:                t.Maker,
		IsBuy:                isBuy,
		SolAmount:            sol,
		TokenAmount:          tokens,
		Price:                price,
		PriceUsd:             price * currentUsdPrice,
		MarketCapSol:         marketCapSol,
		MarketCapUsd:         marketCapSol * currentUsdPrice,
		Platform:             "PUMPSWAP",
		Pool:                 t.Pool,
		QuoteMint:            info.QuoteMint,
		VirtualSolReserves:   0,
		VirtualTokenReserves: 0,
		RealSolReserves:      float64(rawSolReserves) / 1e9,
		RealTokenReserves:    float64(rawTokenReserves) / math.Pow10(meta.Decimals),
		Fee:                  t.ProtocolFee,
		CreatorFee:           t.CoinCreatorFee,
		IsDelayed:            isDelayed,
		LogIndex:             t.LogIndex,
	}

	// --- МГНОВЕННЫЙ КЭШ ДЛЯ RUST EXECUTOR ---
	if c.tenantProjection {
		tokenDelta := tokens
		if isBuy == 0 {
			tokenDelta = -tokens
		}
		c.updateFastBalance(t.Maker, info.Mint, tokenDelta)
	}
	// ---------------------------------------------------

	c.batcher.Push(tradeDb)
	// Firehose: every trade, unfiltered (PNL service consumer).
	c.df.FirehoseTrade(tradeDb)
	if c.tenantProjection && (c.tokens.Contains(info.Mint) || c.wallets.Contains(t.Maker)) {
		c.df.PublishTrade(context.Background(), tradeDb)
	}
}

func CalculateMetrics(tradeSol, tradeToken, reserveSol, reserveToken, supply uint64, decimals int) (solUI, tokenUI, price, mcapSol float64) {
	tokenDiv := math.Pow10(decimals)

	solUI = float64(tradeSol) / 1e9
	tokenUI = float64(tradeToken) / tokenDiv

	price = 0.0
	if tokenUI > 0 {
		price = solUI / tokenUI
	}

	mcapSol = 0.0
	if reserveToken > 0 {
		resSolUI := float64(reserveSol) / 1e9
		resTokUI := float64(reserveToken) / tokenDiv
		mcapSol = (resSolUI / resTokUI) * (float64(supply) / tokenDiv)
	}

	return solUI, tokenUI, price, mcapSol
}

func (c *Client) updateFastBalance(wallet string, mint string, tokenDelta float64) {
	if !c.wallets.Contains(wallet) {
		return
	}

	go func() {
		defer resilience.Recover(c.log, "ws.updateFastBalance")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		key := fmt.Sprintf("wallet:tok:%s:%s", wallet, mint)
		rdb := c.df.Client()

		err := rdb.IncrByFloat(ctx, key, tokenDelta).Err()
		if err == nil {
			rdb.Expire(ctx, key, 1*time.Hour)
		}
	}()
}

// Дискриминаторы
func isTradeEvent(d []byte) bool    { return matchBytes(d, []byte{189, 219, 127, 211, 78, 230, 97, 238}) }
func isCreateEvent(d []byte) bool   { return matchBytes(d, []byte{27, 114, 169, 77, 222, 235, 99, 118}) }
func isCompleteEvent(d []byte) bool { return matchBytes(d, []byte{95, 114, 97, 156, 212, 46, 152, 8}) }
func isPumpSwapBuyEvent(d []byte) bool {
	return matchBytes(d, []byte{103, 244, 82, 31, 44, 245, 119, 119})
}
func isPumpSwapSellEvent(d []byte) bool {
	return matchBytes(d, []byte{62, 47, 55, 10, 165, 3, 220, 42})
}
func isMigrationEvent(d []byte) bool {
	return matchBytes(d, []byte{189, 233, 93, 185, 92, 148, 234, 148})
}

func matchBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *Client) Close() {
	// Ресурсы WebSocket освобождаются через ctx.Cancel() в connectAndListen.
	// Этот метод существует для совместимости с defer wsClient.Close() в app.go.
	c.log.Info("🔌 WebSocket client shutting down (connections close via context)")
}
