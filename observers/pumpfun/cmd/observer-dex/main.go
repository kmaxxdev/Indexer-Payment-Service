package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"sonar-observer/internal/app"
	"sonar-observer/internal/config"
	"sonar-observer/internal/logger"
	"sonar-observer/internal/resilience"

	"go.uber.org/zap"
)

func main() {
	cfg := config.MustLoad()
	log := logger.New(cfg.Env)
	defer log.Sync()

	// Логируем загруженный конфиг (БЕЗ полных секретов!)
	log.Info("⚙️  Loaded Configuration",
		zap.String("Env", cfg.Env),
		zap.String("ClickHouseURL", cfg.ClickHouseURL), // В ClickHouseURL можно спрятать пароль, но для локалки норм
		zap.String("HeliusWSURL", cfg.HeliusWSURL),
		zap.String("HeliusAPIKey", cfg.SafeHeliusKey()),
		zap.String("RabbitMQURL", cfg.RabbitMQURL),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		log.Warn("Received OS signal, initiating graceful shutdown", zap.String("signal", sig.String()))
		cancel()
	}()

	application := app.New(cfg, log)

	// NONSTOP: any escape from app.Run (returned error, or a panic that bubbled
	// past the internal recovers) must restart the app IN-PROCESS, never exit —
	// a crash-exit permanently stops the container under Coolify's fixed retry
	// count. Only a cancelled ctx (SIGTERM) ends the loop for a clean shutdown.
	for ctx.Err() == nil {
		err := runGuarded(ctx, application)
		if ctx.Err() != nil {
			break // graceful shutdown
		}
		if err != nil {
			log.Error("Application exited with error — staying up and restarting",
				zap.Duration("restart_in", resilience.Interval), zap.Error(err))
		} else {
			log.Warn("Application returned unexpectedly — restarting",
				zap.Duration("restart_in", resilience.Interval))
		}
		if !resilience.Sleep(ctx, resilience.Interval) {
			break
		}
	}

	log.Info("✅  Graceful shutdown complete. Bye!")
}

// runGuarded runs application.Run and converts a panic into an error so main's
// restart loop can bring the service back instead of crashing the process.
func runGuarded(ctx context.Context, application *app.App) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic in app.Run: %v", r)
		}
	}()
	return application.Run(ctx)
}
