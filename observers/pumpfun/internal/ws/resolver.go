package ws

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"sonar-observer/internal/resilience"

	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"go.uber.org/zap"
)

const (
	pendingChanSize = 200_000
	prewarmChanSize = 2000
	rpcChunkSize    = 100
	rpcWorkers      = 3
	// tradeTTL — сколько держим неразрезолвленный трейд в очереди, прежде чем
	// дропнуть. Поднято с 15с до 60с: трейды просто стоят в канале, а под
	// контеншеном RPC резолв пула может занять не одну попытку. 60с — дешёвая
	// фора, которая спасает PumpSwap-трейды от молчаливого выпадения из PNL.
	tradeTTL        = 60 * time.Second
	collectInterval = 150 * time.Millisecond
	poolCacheMaxAge = 24 * time.Hour
	gcInterval      = 1 * time.Hour

	// rpcMaxRetries — сколько раз перезапросить GetMultipleAccounts при
	// транзиентной ошибке RPC, прежде чем сдаться по этому чанку.
	rpcMaxRetries = 2
	// rpcRetryBackoff — базовая пауза между ретраями (линейный backoff:
	// 250ms, 500ms). Не молотим RPC в тугой цикл.
	rpcRetryBackoff = 250 * time.Millisecond

	// negCacheTTL — короткий "негативный" кэш для пулов, которые не удалось
	// разрезолвить (мёртвый/неизвестный аккаунт). Не дёргаем RPC по такому
	// пулу повторно в течение этого окна, чтобы не крутить тугой цикл фетчей.
	negCacheTTL = 10 * time.Second

	// dropLogInterval — троттлинг логов о дропнутых трейдах, чтобы при
	// затяжных проблемах RPC лог не захлёбывался.
	dropLogInterval = 5 * time.Second

	// Quote mints we can price. WSOL is native SOL (9 decimals); USDC is a
	// ~$1 stable with 6 decimals, so its pools must be priced differently —
	// the quote side is converted to a SOL-equivalent at the current SOL/USD.
	wsolMint = "So11111111111111111111111111111111111111112"
	usdcMint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
)

type UnresolvedTrade struct {
	Timestamp      time.Time // observe-time: drives isDelayed + resolver TTL — keep
	OnChainTime    time.Time // block time from the event: used for the stored trade row
	Signature      string
	Maker          string
	Pool           string
	IsSwapBuy      bool
	BaseAmount     uint64
	QuoteAmount    uint64
	BaseReserves   uint64
	QuoteReserves  uint64
	ProtocolFee    uint64 // AMM protocol fee paid this trade (quote units)
	CoinCreatorFee uint64 // AMM creator fee paid this trade (quote units)
	LogIndex       int    // position in the tx log set; carried to the firehose DbTrade for projector dedup
}

type PoolInfo struct {
	Mint        string
	QuoteIsBase bool   // quote currency (WSOL/USDC) sits on the pool base (MintA) side
	QuoteIsUsd  bool   // pool quoted in USDC (6 decimals, ~$1) rather than WSOL/SOL
	QuoteMint   string // quote mint address (WSOL or USDC)
	LastSeen    int64
}

type PoolResolver struct {
	rpcClient *rpc.Client
	log       *zap.Logger
	poolCache sync.Map

	// negCache: pool -> unixNano момента неудачного резолва. Короткоживущий
	// (negCacheTTL) "чёрный список", чтобы не пере-фетчить мёртвый пул в цикле.
	negCache sync.Map

	pendingCh chan UnresolvedTrade
	prewarmCh chan string

	processTradeFn func(trade UnresolvedTrade, info PoolInfo)
	resolveMintFn  func(poolAddress string) string

	statsResolved atomic.Uint64
	statsDropped  atomic.Uint64
	statsRpcCalls atomic.Uint64
	statsCached   atomic.Uint64
	statsRpcFails atomic.Uint64

	// lastDropLog — троттлинг лога о дропах (unixNano).
	lastDropLog atomic.Int64
}

func NewPoolResolver(
	rpcEndpoint string,
	log *zap.Logger,
	processTradeFn func(trade UnresolvedTrade, info PoolInfo),
	resolveMintFn func(pool string) string,
) *PoolResolver {
	return &PoolResolver{
		rpcClient:      rpc.New(rpcEndpoint),
		log:            log,
		pendingCh:      make(chan UnresolvedTrade, pendingChanSize),
		prewarmCh:      make(chan string, prewarmChanSize),
		processTradeFn: processTradeFn,
		resolveMintFn:  resolveMintFn,
	}
}

func (r *PoolResolver) ResolveOrQueue(trade UnresolvedTrade) bool {
	if val, ok := r.poolCache.Load(trade.Pool); ok {
		info := val.(*PoolInfo)
		atomic.StoreInt64(&info.LastSeen, time.Now().UnixNano())
		r.processTradeFn(trade, *info)
		r.statsResolved.Add(1)
		return true
	}

	select {
	case r.pendingCh <- trade:
	default:
		r.dropTrade(trade, "pending_queue_full")
	}
	return false
}

// negCached сообщает, помечен ли пул как "неразрезолвимый" в пределах negCacheTTL.
func (r *PoolResolver) negCached(pool string) bool {
	if v, ok := r.negCache.Load(pool); ok {
		if time.Now().UnixNano()-v.(int64) < int64(negCacheTTL) {
			return true
		}
		r.negCache.Delete(pool) // протухло — даём шанс на повторный фетч
	}
	return false
}

// markNeg помечает пул как временно неразрезолвимый.
func (r *PoolResolver) markNeg(pool string) {
	r.negCache.Store(pool, time.Now().UnixNano())
}

// resolveViaPostgres — агрессивный fallback, когда RPC недоступен и on-chain
// layout прочитать нечем. Тащим mint пула из Postgres и принимаем сторону WSOL
// по эвристике QuoteIsBase=false (meme=MintA/base, WSOL=MintB/quote — типовой
// расклад мигрировавших pump-токенов на PumpSwap; см. layout-комментарий в
// fetchChunk). Это спасает трейд от молчаливого выпадения из PNL ценой риска
// инвертированного buy/sell для редких пулов с WSOL=base — приемлемо против
// полной потери трейда. При успехе кладём результат в poolCache, чтобы
// последующие трейды по этому пулу резолвились мгновенно (resolveMintFn сам
// кэширует mint в client'е). Возвращает (info, true) при успехе.
func (r *PoolResolver) resolveViaPostgres(pool string) (PoolInfo, bool) {
	mint := r.resolveMintFn(pool)
	if mint == "" || mint == "unknown_mint" {
		return PoolInfo{}, false
	}
	// Degraded path (RPC down): assume the typical WSOL=MintB/quote layout.
	// A USDC pool resolved here would be mispriced as WSOL, but this only
	// fires when the on-chain layout is unreadable, and the main fetchChunk
	// path detects USDC correctly.
	info := PoolInfo{Mint: mint, QuoteIsBase: false, QuoteIsUsd: false, QuoteMint: wsolMint, LastSeen: time.Now().UnixNano()}
	r.poolCache.Store(pool, &info)
	r.statsCached.Add(1)
	return info, true
}

// dropTrade инкрементит счётчик дропов и троттлит лог (раз в dropLogInterval),
// чтобы при затяжных проблемах RPC оператор видел сигнатуру + причину, но лог
// не захлёбывался.
func (r *PoolResolver) dropTrade(t UnresolvedTrade, reason string) {
	dropped := r.statsDropped.Add(1)

	now := time.Now().UnixNano()
	last := r.lastDropLog.Load()
	if now-last >= int64(dropLogInterval) && r.lastDropLog.CompareAndSwap(last, now) {
		r.log.Warn("🗑️ Dropped unresolved PumpSwap trade",
			zap.String("sig", t.Signature),
			zap.String("pool", t.Pool),
			zap.String("reason", reason),
			zap.Uint64("dropped_total_window", dropped),
		)
	}
}

func (r *PoolResolver) PrewarmPool(poolAddress string) {
	if _, ok := r.poolCache.Load(poolAddress); ok {
		return
	}
	go func() {
		defer resilience.Recover(r.log, "resolver.PrewarmPool")
		time.Sleep(1500 * time.Millisecond)
		select {
		case r.prewarmCh <- poolAddress:
		default:
		}
	}()
}

func (r *PoolResolver) Start(ctx context.Context) {
	go r.collectLoop(ctx)
	go r.gcLoop(ctx)
	go r.statsLoop(ctx)
}

func (r *PoolResolver) collectLoop(ctx context.Context) {
	defer resilience.Recover(r.log, "resolver.collectLoop")
	ticker := time.NewTicker(collectInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Per-tick recover: a panic on one malformed trade/pool must not
			// kill the resolver's collect loop — log it and keep draining.
			func() {
				defer resilience.Recover(r.log, "resolver.processPending")
				r.processPending(ctx)
			}()
		}
	}
}

func (r *PoolResolver) processPending(ctx context.Context) {
	var unresolved []UnresolvedTrade
	poolsNeeded := make(map[string]struct{})
	now := time.Now()

drain:
	for {
		select {
		case trade := <-r.pendingCh:
			if val, ok := r.poolCache.Load(trade.Pool); ok {
				info := val.(*PoolInfo)
				atomic.StoreInt64(&info.LastSeen, now.UnixNano())
				r.processTradeFn(trade, *info)
				r.statsResolved.Add(1)
				continue
			}
			// TTL истёк — перед дропом пробуем последний дешёвый шанс через
			// Postgres-fallback, чтобы трейд не выпал из PNL молча.
			if now.Sub(trade.Timestamp) > tradeTTL {
				if info, ok := r.resolveViaPostgres(trade.Pool); ok {
					r.processTradeFn(trade, info)
					r.statsResolved.Add(1)
				} else {
					r.dropTrade(trade, "ttl_expired")
				}
				continue
			}
			unresolved = append(unresolved, trade)
			// Пул в негативном кэше (мёртвый) — не гоняем по нему RPC снова.
			if !r.negCached(trade.Pool) {
				poolsNeeded[trade.Pool] = struct{}{}
			}
		default:
			break drain
		}
	}

drainPrewarm:
	for {
		select {
		case p := <-r.prewarmCh:
			if _, ok := r.poolCache.Load(p); !ok {
				poolsNeeded[p] = struct{}{}
			}
		default:
			break drainPrewarm
		}
	}

	if len(poolsNeeded) == 0 && len(unresolved) == 0 {
		return
	}

	if len(poolsNeeded) > 0 {
		r.fetchPools(ctx, poolsNeeded)
	}

	// pgFailed — пулы, по которым Postgres-fallback уже не дал результата в
	// этом проходе; не дёргаем БД повторно (несколько трейдов делят пул).
	pgFailed := make(map[string]bool)

	for _, trade := range unresolved {
		// poolCache мог пополниться выше — как RPC-фетчем, так и успешным
		// Postgres-fallback'ом для трейда по тому же пулу в этом цикле.
		if val, ok := r.poolCache.Load(trade.Pool); ok {
			info := val.(*PoolInfo)
			atomic.StoreInt64(&info.LastSeen, now.UnixNano())
			r.processTradeFn(trade, *info)
			r.statsResolved.Add(1)
			continue
		}

		// RPC не разрезолвил пул. Агрессивный Postgres-fallback — один раз
		// на пул за проход, ДО любого дропа. При успехе info лёг в poolCache.
		if !pgFailed[trade.Pool] {
			if info, ok := r.resolveViaPostgres(trade.Pool); ok {
				r.processTradeFn(trade, info)
				r.statsResolved.Add(1)
				continue
			}
			pgFailed[trade.Pool] = true
		}

		// Пул не резолвится ни по RPC, ни по Postgres. Помечаем негативно,
		// чтобы следующий тик не гонял по нему RPC впустую.
		r.markNeg(trade.Pool)

		// Ещё в пределах TTL — кладём обратно в очередь на следующий проход
		// (RPC может прийти в себя). Иначе — окончательный дроп с логом.
		if time.Since(trade.Timestamp) < tradeTTL {
			select {
			case r.pendingCh <- trade:
			default:
				r.dropTrade(trade, "pending_queue_full")
			}
		} else {
			r.dropTrade(trade, "ttl_expired_unresolved")
		}
	}
}

func (r *PoolResolver) fetchPools(ctx context.Context, poolsNeeded map[string]struct{}) {
	addrs := make([]string, 0, len(poolsNeeded))
	for addr := range poolsNeeded {
		addrs = append(addrs, addr)
	}

	var chunks [][]string
	for i := 0; i < len(addrs); i += rpcChunkSize {
		end := i + rpcChunkSize
		if end > len(addrs) {
			end = len(addrs)
		}
		chunks = append(chunks, addrs[i:end])
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, rpcWorkers)

	for _, chunk := range chunks {
		wg.Add(1)
		sem <- struct{}{}
		go func(chunk []string) {
			defer wg.Done()
			defer func() { <-sem }()
			defer resilience.Recover(r.log, "resolver.fetchChunk")
			r.fetchChunk(ctx, chunk)
		}(chunk)
	}
	wg.Wait()
}

func (r *PoolResolver) fetchChunk(ctx context.Context, chunk []string) {
	pubkeys := make([]solana.PublicKey, 0, len(chunk))
	for _, addr := range chunk {
		if pk, err := solana.PublicKeyFromBase58(addr); err == nil {
			pubkeys = append(pubkeys, pk)
		}
	}

	// Bounded retry с линейным backoff: транзиентные сбои RPC (таймаут, 429,
	// сетевой обрыв) часто проходят со второй-третьей попытки. Не разрезолвив
	// пул, мы НЕ дропаем трейд здесь — он остаётся в unresolved и пойдёт через
	// Postgres-fallback / повторную очередь в processPending.
	var resp *rpc.GetMultipleAccountsResult
	var err error
	for attempt := 0; attempt <= rpcMaxRetries; attempt++ {
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		r.statsRpcCalls.Add(1)
		resp, err = r.rpcClient.GetMultipleAccounts(rpcCtx, pubkeys...)
		cancel()
		if err == nil {
			break
		}
		r.statsRpcFails.Add(1)
		if ctx.Err() != nil {
			return // shutdown — не ретраим
		}
		if attempt < rpcMaxRetries {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(attempt+1) * rpcRetryBackoff):
			}
		}
	}
	if err != nil {
		r.log.Error("RPC GetMultipleAccounts failed after retries",
			zap.Error(err),
			zap.Int("chunk", len(chunk)),
			zap.Int("retries", rpcMaxRetries),
		)
		return
	}

	wsolPubkey := solana.MustPublicKeyFromBase58(wsolMint)
	usdcPubkey := solana.MustPublicKeyFromBase58(usdcMint)
	wsolBytes := wsolPubkey.Bytes()
	now := time.Now().UnixNano()

	for j, account := range resp.Value {
		if account == nil {
			continue
		}

		data := account.Data.GetBinary()
		poolAddr := chunk[j]

		var finalMint string
		var quoteIsBase bool
		var quoteIsUsd bool
		var quoteMint string
		resolved := false

		// ═══════════════════════════════════════════════════════════════
		// PumpSwap Pool Layout (pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA)
		//
		// Подтверждено диагностикой от 2026-03-09:
		//   WSOL на byte offset 43 → MintA = data[43:75]
		//   WSOL на byte offset 75 → MintB = data[75:107]
		//
		// Реальный on-chain layout:
		//   data[0:8]     = Discriminator (f19a6d0411b16dbc)
		//   data[8:40]    = Pool Authority / PDA (32 bytes)
		//   data[40:43]   = Flags: bump, pool_type, is_locked (3 bytes)
		//   data[43:75]   = Mint A (32 bytes) — контрактный "Base"
		//   data[75:107]  = Mint B (32 bytes) — контрактный "Quote"
		//   data[107:139] = Vault A (ATA)
		//   data[139:171] = Vault B (ATA)
		//   ... далее fee config, reserves и т.д.
		//
		// Размеры аккаунтов: 245 или 300-301 байт.
		// ═══════════════════════════════════════════════════════════════

		if len(data) >= 107 {
			mintA := solana.PublicKeyFromBytes(data[43:75])
			mintB := solana.PublicKeyFromBytes(data[75:107])

			switch {
			case mintA.Equals(wsolPubkey):
				// WSOL = MintA (контрактный base)
				quoteIsBase = true
				quoteMint = wsolMint
				finalMint = mintB.String()
				resolved = true
			case mintB.Equals(wsolPubkey):
				// WSOL = MintB (контрактный quote)
				quoteMint = wsolMint
				finalMint = mintA.String()
				resolved = true
			case mintA.Equals(usdcPubkey):
				// USDC = MintA (контрактный base)
				quoteIsBase = true
				quoteIsUsd = true
				quoteMint = usdcMint
				finalMint = mintB.String()
				resolved = true
			case mintB.Equals(usdcPubkey):
				// USDC = MintB (контрактный quote)
				quoteIsUsd = true
				quoteMint = usdcMint
				finalMint = mintA.String()
				resolved = true
			}
		}

		// Fallback: bytes.Index — только на известных оффсетах.
		// Старый brute-force (idxWsol-32) давал мусор из-за 3-байтного gap.
		if !resolved && len(data) >= 107 {
			idxWsol := bytes.Index(data, wsolBytes)
			if idxWsol != -1 {
				switch idxWsol {
				case 43:
					// WSOL = MintA. MintB = data[75:107]
					mintB := solana.PublicKeyFromBytes(data[75:107])
					if !mintB.IsZero() && !mintB.Equals(wsolPubkey) {
						quoteIsBase = true
						quoteMint = wsolMint
						finalMint = mintB.String()
						resolved = true
					}
				case 75:
					// WSOL = MintB. MintA = data[43:75]
					mintA := solana.PublicKeyFromBytes(data[43:75])
					if !mintA.IsZero() && !mintA.Equals(wsolPubkey) {
						quoteMint = wsolMint
						finalMint = mintA.String()
						resolved = true
					}
				default:
					r.log.Warn("⚠️ WSOL at unexpected offset",
						zap.String("pool", poolAddr[:16]),
						zap.Int("offset", idxWsol),
						zap.Int("data_len", len(data)),
					)
				}
			}
		}

		// Fallback: Postgres
		if !resolved && len(data) >= 107 {
			dbMintStr := r.resolveMintFn(poolAddr)
			if dbMintStr != "" && dbMintStr != "unknown_mint" {
				// DB data is untrusted: a malformed mint must NOT panic the
				// process (MustPublicKeyFromBase58). Parse safely and skip.
				dbMintPk, err := solana.PublicKeyFromBase58(dbMintStr)
				if err != nil {
					r.log.Warn("⚠️ Skipping malformed DB mint from resolver",
						zap.String("pool", poolAddr), zap.String("mint", dbMintStr), zap.Error(err))
					continue
				}
				dbMintBytes := dbMintPk.Bytes()
				idxWsol := bytes.Index(data, wsolBytes)
				idxMeme := bytes.Index(data, dbMintBytes)

				if idxWsol != -1 && idxMeme != -1 {
					quoteIsBase = idxWsol < idxMeme
					quoteMint = wsolMint
					finalMint = dbMintStr
					resolved = true
				}
			}
		}

		if resolved && finalMint != "" {
			r.poolCache.Store(poolAddr, &PoolInfo{
				Mint:        finalMint,
				QuoteIsBase: quoteIsBase,
				QuoteIsUsd:  quoteIsUsd,
				QuoteMint:   quoteMint,
				LastSeen:    now,
			})
			r.statsCached.Add(1)
		}
	}
}

func (r *PoolResolver) gcLoop(ctx context.Context) {
	defer resilience.Recover(r.log, "resolver.gcLoop")
	ticker := time.NewTicker(gcInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-poolCacheMaxAge).UnixNano()
			deleted := 0
			r.poolCache.Range(func(key, value any) bool {
				info := value.(*PoolInfo)
				if atomic.LoadInt64(&info.LastSeen) < cutoff {
					r.poolCache.Delete(key)
					deleted++
				}
				return true
			})
			if deleted > 0 {
				r.log.Info("🧹 Pool cache GC", zap.Int("deleted", deleted))
			}

			// Чистим протухшие записи негативного кэша (TTL короткий, но
			// мёртвый пул без новых трейдов иначе залёг бы навсегда).
			negCutoff := time.Now().UnixNano() - int64(negCacheTTL)
			r.negCache.Range(func(key, value any) bool {
				if value.(int64) < negCutoff {
					r.negCache.Delete(key)
				}
				return true
			})
		}
	}
}

func (r *PoolResolver) statsLoop(ctx context.Context) {
	defer resilience.Recover(r.log, "resolver.statsLoop")
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			resolved := r.statsResolved.Swap(0)
			dropped := r.statsDropped.Swap(0)
			rpcCalls := r.statsRpcCalls.Swap(0)
			rpcFails := r.statsRpcFails.Swap(0)
			cached := r.statsCached.Swap(0)
			pendingLen := len(r.pendingCh)

			cacheSize := 0
			r.poolCache.Range(func(_, _ any) bool {
				cacheSize++
				return true
			})

			r.log.Info("📊 Resolver stats (30s)",
				zap.Uint64("resolved", resolved),
				zap.Uint64("dropped", dropped),
				zap.Uint64("newly_cached", cached),
				zap.Uint64("rpc_calls", rpcCalls),
				zap.Uint64("rpc_fails", rpcFails),
				zap.Int("pending_queue", pendingLen),
				zap.Int("pool_cache_size", cacheSize),
			)
		}
	}
}
