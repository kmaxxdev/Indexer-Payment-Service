package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sonar-observer/internal/config"
	"sonar-observer/internal/logger"
	"sonar-observer/internal/resilience"
	"sonar-observer/internal/storage/clickhouse"
	"sonar-observer/internal/storage/postgres"
	"sonar-observer/internal/webhook"

	"go.uber.org/zap"
)

func main() {
	cfg := config.MustLoad()
	log := logger.New(cfg.Env)
	defer log.Sync()

	log.Info("🛡️ Starting Wallet Observer (Webhook Mode)")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Warn("Shutting down Wallet Observer...")
		cancel()
	}()

	// 1. Подключаем ClickHouse и Батчер Балансов — retry forever, never Fatal.
	chClient, ok := resilience.ConnectForever(ctx, log, "clickhouse", func(ctx context.Context) (*clickhouse.Client, error) {
		return clickhouse.New(ctx, cfg.ClickHouseURL, cfg.ClickHouseMigrationURL, log)
	})
	if !ok {
		return // ctx cancelled during retries — clean shutdown
	}
	defer chClient.Close()
	balanceBatcher := clickhouse.NewBalanceBatcher(chClient, log)

	// 2. Подключаем Postgres и грузим кошельки с пагинацией! — retry forever.
	pgClient, ok := resilience.ConnectForever(ctx, log, "postgres", func(ctx context.Context) (*postgres.Client, error) {
		return postgres.New(ctx, cfg.DatabaseURL, log)
	})
	if !ok {
		return // ctx cancelled during retries — clean shutdown
	}
	defer pgClient.Close()

	totalLoaded := 0
	batchSize := 10000
	offset := 0

	for {
		// Retry the FAILED page forever instead of Fatal: a mid-pagination DB
		// blip must not kill the process. Only ctx cancellation aborts.
		var wallets []string
		if pageOK := resilience.DoForever(ctx, log, "LoadWalletsPaged", func(ctx context.Context) error {
			w, err := pgClient.LoadWalletsPaged(ctx, batchSize, offset)
			if err != nil {
				return err
			}
			wallets = w
			return nil
		}); !pageOK {
			return // ctx cancelled during retries — clean shutdown
		}

		if len(wallets) == 0 {
			break // Больше кошельков нет
		}

		totalLoaded += len(wallets)
		offset += batchSize
		log.Info("📦 Loaded wallet batch", zap.Int("current_batch", len(wallets)), zap.Int("total_loaded", totalLoaded))

		// TODO: Отправить этот массив кошельков в API Helius для обновления Webhook'а
		time.Sleep(100 * time.Millisecond) // Даем базе подышать
	}

	log.Info("✅ Finished loading wallets", zap.Int("final_count", totalLoaded))

	// 3. Запускаем HTTP сервер для приема вебхуков от Helius. Supervise: on any
	// listen failure or panic it logs and re-listens every 10s, never Fatal.
	whServer := webhook.NewServer(log, balanceBatcher)
	resilience.Supervise(ctx, log, "webhook-server", func(ctx context.Context) error {
		return whServer.Start(":8080")
	})

	<-ctx.Done()
	log.Info("Graceful shutdown complete.")
}
