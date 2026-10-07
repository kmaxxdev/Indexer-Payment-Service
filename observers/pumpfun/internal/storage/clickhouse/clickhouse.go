package clickhouse

import (
	"context"
	"embed"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/clickhouse"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"go.uber.org/zap"
)

//go:embed migrations/*.sql
var fs embed.FS

type Client struct {
	Conn driver.Conn
	log  *zap.Logger
}

func New(ctx context.Context, dsn string, mdsn string, log *zap.Logger) (*Client, error) {
	opt, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to parse ClickHouse DSN: %w", err)
	}

	opt.DialTimeout = 5 * time.Second
	opt.MaxOpenConns = 20
	opt.MaxIdleConns = 5
	opt.ConnMaxLifetime = time.Hour

	conn, err := clickhouse.Open(opt)
	if err != nil {
		return nil, fmt.Errorf("failed to open clickhouse connection: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping clickhouse: %w", err)
	}

	c := &Client{Conn: conn, log: log}

	// Запускаем миграции при старте сервиса
	if err := c.runMigrations(mdsn); err != nil {
		return nil, fmt.Errorf("failed to run migrations: %w", err)
	}

	log.Info("✅  Successfully connected to ClickHouse", zap.String("host", opt.Addr[0]))
	return c, nil
}

func (c *Client) runMigrations(dsn string) error {
	c.log.Info("🔄  Running ClickHouse migrations...")

	d, err := iofs.New(fs, "migrations")
	if err != nil {
		return fmt.Errorf("failed to load embedded migrations: %w", err)
	}

	m, err := migrate.NewWithSourceInstance("iofs", d, dsn)
	if err != nil {
		return fmt.Errorf("failed to init migrate instance: %w", err)
	}

	err = m.Up()
	if err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("migration up failed: %w", err)
	}

	if err == migrate.ErrNoChange {
		c.log.Info("✅  ClickHouse schema is up to date (no changes)")
	} else {
		c.log.Info("✅  ClickHouse migrations applied successfully!")
	}

	return nil
}

func (c *Client) Close() error {
	if c.Conn != nil {
		c.log.Info("🔌  Closing ClickHouse connection")
		return c.Conn.Close()
	}
	return nil
}
