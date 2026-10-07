package app

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"sonar-observer/internal/broker/dragonfly"
	"sonar-observer/internal/broker/rabbitmq"
	"sonar-observer/internal/config"
	"sonar-observer/internal/domain/event"
	"sonar-observer/internal/domain/token"
	"sonar-observer/internal/domain/wallet"
	"sonar-observer/internal/health"
	"sonar-observer/internal/oracle"
	"sonar-observer/internal/projector"
	"sonar-observer/internal/resilience"
	"sonar-observer/internal/stats"
	"sonar-observer/internal/storage/clickhouse"
	"sonar-observer/internal/storage/postgres"
	"sonar-observer/internal/ws"

	"go.uber.org/zap"
)

type App struct {
	cfg *config.Config
	log *zap.Logger
}

func New(cfg *config.Config, log *zap.Logger) *App {
	return &App{
		cfg: cfg,
		log: log,
	}
}

func (a *App) Run(ctx context.Context) error {
	a.log.Info("🚀  Starting Sonar Murmur Observer on Go",
		zap.String("env", a.cfg.Env),
		zap.String("mode", a.cfg.Mode),
	)

	// 0. Health Server (поднимаем первым — Coolify healthcheck не должен ждать БД)
	healthSrv := health.NewServer(a.log)

	// Подключаем hook к логгеру: теперь все a.log.Error() автоматически
	// инкрементят error counter в health server. Заменяем a.log на обёрнутую версию.
	a.log = healthSrv.AttachToLogger(a.log)

	go func() {
		if err := healthSrv.Start(a.cfg.HealthPort); err != nil {
			a.log.Error("Health server crashed", zap.Error(err))
		}
	}()

	// Shared-indexer seam: split the observer into a shared market-data plane
	// (ingest) and a per-terminal tenant plane (projector). Default "all" keeps
	// the single-instance wiring exactly as before.
	switch a.cfg.Mode {
	case "ingest":
		return a.runIngest(ctx, healthSrv)
	case "projector":
		return a.runProjector(ctx, healthSrv)
	default: // "all"
		return a.runAll(ctx, healthSrv)
	}
}

// runAll is the original single-instance wiring: Helius → ClickHouse + BUS
// firehose + oracle AND the tenant side-effects (hot_trades / wallet:tok /
// solana-tokens / observer_events). bus==app by default, so nothing changes.
func (a *App) runAll(ctx context.Context, healthSrv *health.Server) error {
	// 1. In-Memory Filter
	walletFilter := wallet.NewFilter()

	// 2. PostgreSQL (Выгрузка кошельков) — retry forever, never Fatal.
	pgClient, ok := resilience.ConnectForever(ctx, a.log, "postgres", func(ctx context.Context) (*postgres.Client, error) {
		return postgres.New(ctx, a.cfg.DatabaseURL, a.log)
	})
	if !ok {
		return nil // ctx cancelled during retries — clean shutdown
	}
	defer pgClient.Close()

	var pubkeys []string
	if loaded := resilience.DoForever(ctx, a.log, "postgres.LoadAllWallets", func(ctx context.Context) error {
		pk, err := pgClient.LoadAllWallets(ctx)
		if err != nil {
			return err
		}
		pubkeys = pk
		return nil
	}); !loaded {
		return nil
	}
	walletFilter.Add(pubkeys...)
	a.log.Info("🛡️  Loaded wallets into in-memory filter", zap.Int("count", walletFilter.Count()))

	// 3. ClickHouse — retry forever, never Fatal.
	chClient, ok := resilience.ConnectForever(ctx, a.log, "clickhouse", func(ctx context.Context) (*clickhouse.Client, error) {
		return clickhouse.New(ctx, a.cfg.ClickHouseURL, a.cfg.ClickHouseMigrationURL, a.log)
	})
	if !ok {
		return nil
	}
	defer chClient.Close()

	tradeBatcher := clickhouse.NewTradeBatcher(chClient, a.log)
	defer tradeBatcher.Close()
	balanceBatcher := clickhouse.NewBalanceBatcher(chClient, a.log)
	defer balanceBatcher.Close()

	// 3.1 Dragonfly — retry forever, never Fatal.
	dfClient, ok := resilience.ConnectForever(ctx, a.log, "dragonfly", func(context.Context) (*dragonfly.Client, error) {
		return dragonfly.New(a.cfg.DragonflyURL, a.log)
	})
	if !ok {
		return nil
	}
	defer dfClient.Close()

	// 3.1.1 Firehose: full unfiltered trade/event stream for the PNL service
	dfClient.EnableFirehose(dragonfly.FirehoseConfig{
		Enabled:      a.cfg.FirehoseEnabled,
		TradesStream: a.cfg.FirehoseTradesStream,
		EventsStream: a.cfg.FirehoseEventsStream,
		MaxLen:       a.cfg.FirehoseMaxLen,
		EventsMaxLen: a.cfg.FirehoseEventsMaxLen,
	})

	// 3.2 Запуск Оракула (USD Price)
	oracleWorker := oracle.NewPriceUpdater(dfClient, a.log, a.cfg.DefaultSolPrice)
	oracleWorker.Start(ctx)

	tokenFilter := token.NewFilter()

	// 3.3 Инициализация трекера <---
	tracker := stats.NewTracker(a.log, a.cfg.Env)
	tracker.StartReporters(ctx, func() float64 {
		p, _ := dfClient.GetSolPrice(ctx)
		return p
	})

	// 4. RabbitMQ (Broadcast / Fanout Receiver) — retry forever, never Fatal.
	rmqClient, ok := resilience.ConnectForever(ctx, a.log, "rabbitmq", func(context.Context) (*rabbitmq.Client, error) {
		return rabbitmq.New(a.cfg.RabbitMQURL, a.log)
	})
	if !ok {
		return nil
	}
	defer rmqClient.Close()

	// Handler больше не возвращает []byte, так как нам не нужно отправлять ответ (RPC)
	cmdHandler := func(msg []byte) {
		defer resilience.Recover(a.log, "rabbitmq-cmdHandler")
		var cmd event.Command

		if err := json.Unmarshal(msg, &cmd); err != nil {
			a.log.Error("Invalid JSON received via RabbitMQ", zap.Error(err))
			return
		}

		switch cmd.Action {
		case "add_wallets":
			walletFilter.Add(cmd.Data...)
			a.log.Info("📥  Broadcast received: Added wallets to filter", zap.Int("added", len(cmd.Data)), zap.Int("total_tracking", walletFilter.Count()))
		case "reload_all":
			keys, err := pgClient.LoadAllWallets(ctx)
			if err == nil {
				walletFilter.ReplaceAll(keys)
				a.log.Info("🔄  Broadcast received: Reloaded all wallets", zap.Int("total_tracking", walletFilter.Count()))
			}
		case "subscribe_token":
			tokenFilter.Add(cmd.Data...)
		case "unsubscribe_token":
			tokenFilter.Remove(cmd.Data...)
		}
	}

	// Запускаем слушатель широковещательных эвентов (Pub/Sub). The listener now
	// self-reconnects internally, so a setup hiccup is logged, not fatal.
	if err := rmqClient.ListenFanout(ctx, "observer_events", cmdHandler); err != nil {
		a.log.Error("RabbitMQ fanout listener setup returned an error (listener self-reconnects)", zap.Error(err))
	}

	// 5. Helius Enhanced WebSockets
	wsUrl := a.cfg.HeliusWSURL
	if a.cfg.HeliusAPIKey != "" {
		if !strings.Contains(wsUrl, "?api-key=") {
			wsUrl = wsUrl + "/?api-key=" + a.cfg.HeliusAPIKey
		} else if strings.HasSuffix(wsUrl, "?api-key=") {
			wsUrl = wsUrl + a.cfg.HeliusAPIKey
		}
	}

	wsClient, err := ws.New(
		ctx,
		wsUrl,
		a.log,
		tradeBatcher,
		balanceBatcher,
		dfClient,
		tokenFilter,
		walletFilter,
		pgClient,
		tracker,
		a.cfg.DefaultSolPrice,
		true, // tenantProjection: "all" mode owns the per-terminal side-effects
	)
	// ws.New / SubscribeStarts never actually error (the Helius reconnect loop is
	// internal + forever); on the off chance they do, log and stay up.
	if err != nil {
		a.log.Error("Failed to connect to Helius WebSockets", zap.Error(err))
	}
	defer wsClient.Close()

	if err := wsClient.SubscribeStarts(ctx); err != nil {
		a.log.Error("Failed to subscribe to streams", zap.Error(err))
	}

	a.log.Info("✅ All systems online, health server responding on " + a.cfg.HealthPort)

	// Главный цикл
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			a.log.Info("🛑  Shutting down gracefully...")
			return nil
		case <-ticker.C:
			a.log.Debug("📡  Observer heartbeat...", zap.Int("tracking_wallets", walletFilter.Count()))
		}
	}
}

// runIngest is the shared market-data producer: Helius → ClickHouse + BUS
// firehose + oracle. No tenant projection (no hot_trades / wallet:tok /
// solana-tokens writes, no observer_events). Postgres is kept read-only for the
// pool→mint resolver fallback so ClickHouse trades keep a resolved mint.
func (a *App) runIngest(ctx context.Context, healthSrv *health.Server) error {
	a.log.Info("🧩  OBSERVER_MODE=ingest — shared market-data plane (no tenant projection)")

	// Postgres is OPTIONAL in ingest. It backs ONLY the resolver's degraded
	// pool→mint fallback (resolveMintFromPool → GetMintByPool on a tenant
	// solana-tokens table), which fires solely when the on-chain RPC read is
	// unavailable. A SHARED ingest plane serving many terminals must not couple
	// to any single tenant DB, so an empty DATABASE_URL runs the resolver on the
	// in-memory cache + on-chain RPC path only. Wallets are never loaded here
	// (no tenant filter in ingest), and all pg WRITES are tenantProjection-gated
	// (off in ingest), so a nil client is safe.
	var pgClient *postgres.Client
	if a.cfg.DatabaseURL != "" {
		var ok bool
		pgClient, ok = resilience.ConnectForever(ctx, a.log, "postgres", func(ctx context.Context) (*postgres.Client, error) {
			return postgres.New(ctx, a.cfg.DatabaseURL, a.log)
		})
		if !ok {
			return nil // ctx cancelled during retries — clean shutdown
		}
		defer pgClient.Close()
	} else {
		a.log.Info("🧩  ingest: no DATABASE_URL — tenant-agnostic (pool→mint DB fallback disabled, on-chain RPC only)")
	}

	// ClickHouse — the single writer to `trades`. Retry forever, never Fatal.
	chClient, ok := resilience.ConnectForever(ctx, a.log, "clickhouse", func(ctx context.Context) (*clickhouse.Client, error) {
		return clickhouse.New(ctx, a.cfg.ClickHouseURL, a.cfg.ClickHouseMigrationURL, a.log)
	})
	if !ok {
		return nil
	}
	defer chClient.Close()

	tradeBatcher := clickhouse.NewTradeBatcher(chClient, a.log)
	defer tradeBatcher.Close()
	balanceBatcher := clickhouse.NewBalanceBatcher(chClient, a.log)
	defer balanceBatcher.Close()

	// Dragonfly BUS: firehose producer + oracle (global:sol_price). Retry forever.
	dfBus, ok := resilience.ConnectForever(ctx, a.log, "dragonfly-bus", func(context.Context) (*dragonfly.Client, error) {
		return dragonfly.New(a.cfg.BusDragonflyURL, a.log)
	})
	if !ok {
		return nil
	}
	defer dfBus.Close()

	dfBus.EnableFirehose(dragonfly.FirehoseConfig{
		Enabled:      a.cfg.FirehoseEnabled,
		TradesStream: a.cfg.FirehoseTradesStream,
		EventsStream: a.cfg.FirehoseEventsStream,
		MaxLen:       a.cfg.FirehoseMaxLen,
		EventsMaxLen: a.cfg.FirehoseEventsMaxLen,
	})

	oracleWorker := oracle.NewPriceUpdater(dfBus, a.log, a.cfg.DefaultSolPrice)
	oracleWorker.Start(ctx)

	tracker := stats.NewTracker(a.log, a.cfg.Env)
	tracker.StartReporters(ctx, func() float64 {
		p, _ := dfBus.GetSolPrice(ctx)
		return p
	})

	// Empty tenant filters: with tenantProjection=false the ws client never
	// consults them, but ws.New still requires the values.
	tokenFilter := token.NewFilter()
	walletFilter := wallet.NewFilter()

	wsUrl := a.cfg.HeliusWSURL
	if a.cfg.HeliusAPIKey != "" {
		if !strings.Contains(wsUrl, "?api-key=") {
			wsUrl = wsUrl + "/?api-key=" + a.cfg.HeliusAPIKey
		} else if strings.HasSuffix(wsUrl, "?api-key=") {
			wsUrl = wsUrl + a.cfg.HeliusAPIKey
		}
	}

	wsClient, err := ws.New(
		ctx,
		wsUrl,
		a.log,
		tradeBatcher,
		balanceBatcher,
		dfBus,
		tokenFilter,
		walletFilter,
		pgClient,
		tracker,
		a.cfg.DefaultSolPrice,
		false, // tenantProjection: ingest is a pure market-data producer
	)
	// ws.New / SubscribeStarts never actually error (internal forever-reconnect);
	// on the off chance they do, log and stay up rather than exit.
	if err != nil {
		a.log.Error("Failed to connect to Helius WebSockets", zap.Error(err))
	}
	defer wsClient.Close()

	if err := wsClient.SubscribeStarts(ctx); err != nil {
		a.log.Error("Failed to subscribe to streams", zap.Error(err))
	}

	a.log.Info("✅ Ingest online (firehose → BUS, trades → ClickHouse), health on " + a.cfg.HealthPort)

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			a.log.Info("🛑  Shutting down gracefully...")
			return nil
		case <-ticker.C:
			a.log.Debug("📡  Ingest heartbeat...")
		}
	}
}

// runProjector is the per-terminal tenant plane: it consumes the shared BUS
// firehose and projects it onto this terminal's APP dragonfly (hot_trades,
// wallet:tok) + tenant Postgres (solana-tokens). No Helius, no ClickHouse, no
// oracle.
func (a *App) runProjector(ctx context.Context, healthSrv *health.Server) error {
	a.log.Info("🧩  OBSERVER_MODE=projector — per-terminal tenant plane (no Helius/ClickHouse)")

	// Guard against the silent firehose split: on a SHARED bus (bus != app),
	// two projectors sharing the default consumer group would load-balance the
	// stream and each terminal would see only ~half the trades/events. Force a
	// distinct OBSERVER_PROJECTOR_GROUP per terminal.
	if a.cfg.BusDragonflyURL != a.cfg.DragonflyURL && a.cfg.ProjectorGroup == "observer-projector" {
		// Loud misconfig warning, but DO NOT exit — a crash-exit permanently
		// stops the container. Run degraded (split firehose) rather than dead.
		a.log.Error("⚠️  MISCONFIG: OBSERVER_MODE=projector on a shared BUS_DRAGONFLY_URL requires a DISTINCT OBSERVER_PROJECTOR_GROUP per terminal — the default 'observer-projector' would split the firehose between terminals. Set OBSERVER_PROJECTOR_GROUP=<terminal-id>. Continuing anyway (degraded).")
	}

	// In-memory tenant filters, hydrated from Postgres + observer_events.
	walletFilter := wallet.NewFilter()
	tokenFilter := token.NewFilter()

	// Postgres: tenant wallet load + solana-tokens upsert/migration writes.
	pgClient, ok := resilience.ConnectForever(ctx, a.log, "postgres", func(ctx context.Context) (*postgres.Client, error) {
		return postgres.New(ctx, a.cfg.DatabaseURL, a.log)
	})
	if !ok {
		return nil // ctx cancelled during retries — clean shutdown
	}
	defer pgClient.Close()

	var pubkeys []string
	if loaded := resilience.DoForever(ctx, a.log, "postgres.LoadAllWallets", func(ctx context.Context) error {
		pk, err := pgClient.LoadAllWallets(ctx)
		if err != nil {
			return err
		}
		pubkeys = pk
		return nil
	}); !loaded {
		return nil
	}
	walletFilter.Add(pubkeys...)
	a.log.Info("🛡️  Loaded wallets into in-memory filter", zap.Int("count", walletFilter.Count()))

	// Dragonfly BUS: firehose consumer source (fh:trades / fh:events). Retry forever.
	dfBus, ok := resilience.ConnectForever(ctx, a.log, "dragonfly-bus", func(context.Context) (*dragonfly.Client, error) {
		return dragonfly.New(a.cfg.BusDragonflyURL, a.log)
	})
	if !ok {
		return nil
	}
	defer dfBus.Close()

	// Dragonfly APP: per-terminal sink (hot_trades pub/sub + wallet:tok cache). Retry forever.
	dfApp, ok := resilience.ConnectForever(ctx, a.log, "dragonfly-app", func(context.Context) (*dragonfly.Client, error) {
		return dragonfly.New(a.cfg.DragonflyURL, a.log)
	})
	if !ok {
		return nil
	}
	defer dfApp.Close()

	// RabbitMQ: honor the same observer_events broadcasts as "all" mode so the
	// tenant filters stay in sync (add_wallets / reload_all / subscribe_token). Retry forever.
	rmqClient, ok := resilience.ConnectForever(ctx, a.log, "rabbitmq", func(context.Context) (*rabbitmq.Client, error) {
		return rabbitmq.New(a.cfg.RabbitMQURL, a.log)
	})
	if !ok {
		return nil
	}
	defer rmqClient.Close()

	cmdHandler := func(msg []byte) {
		defer resilience.Recover(a.log, "rabbitmq-cmdHandler")
		var cmd event.Command
		if err := json.Unmarshal(msg, &cmd); err != nil {
			a.log.Error("Invalid JSON received via RabbitMQ", zap.Error(err))
			return
		}
		switch cmd.Action {
		case "add_wallets":
			walletFilter.Add(cmd.Data...)
			a.log.Info("📥  Broadcast received: Added wallets to filter", zap.Int("added", len(cmd.Data)), zap.Int("total_tracking", walletFilter.Count()))
		case "reload_all":
			keys, err := pgClient.LoadAllWallets(ctx)
			if err == nil {
				walletFilter.ReplaceAll(keys)
				a.log.Info("🔄  Broadcast received: Reloaded all wallets", zap.Int("total_tracking", walletFilter.Count()))
			}
		case "subscribe_token":
			tokenFilter.Add(cmd.Data...)
		case "unsubscribe_token":
			tokenFilter.Remove(cmd.Data...)
		}
	}

	// Self-reconnecting listener: a setup hiccup is logged, not fatal.
	if err := rmqClient.ListenFanout(ctx, "observer_events", cmdHandler); err != nil {
		a.log.Error("RabbitMQ fanout listener setup returned an error (listener self-reconnects)", zap.Error(err))
	}

	proj := projector.New(a.log, dfBus, dfApp, pgClient, walletFilter, tokenFilter, projector.Config{
		Group:        a.cfg.ProjectorGroup,
		TradesStream: a.cfg.FirehoseTradesStream,
		EventsStream: a.cfg.FirehoseEventsStream,
	})
	// proj.Start retries ensureGroup internally (forever) before launching the
	// consumers, so it only returns non-nil on ctx cancellation — log, never Fatal.
	if err := proj.Start(ctx); err != nil {
		a.log.Error("Projector consumers returned an error (ensureGroup retried internally)", zap.Error(err))
	}

	a.log.Info("✅ Projector online (BUS firehose → APP hot_trades + tenant Postgres), health on " + a.cfg.HealthPort)

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			a.log.Info("🛑  Shutting down gracefully...")
			return nil
		case <-ticker.C:
			a.log.Debug("📡  Projector heartbeat...", zap.Int("tracking_wallets", walletFilter.Count()))
		}
	}
}
