package dragonfly

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"sonar-observer/internal/storage/clickhouse"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type Client struct {
	rdb *redis.Client
	log *zap.Logger
	fh  *firehose // nil when firehose is disabled
}

func New(url string, log *zap.Logger) (*Client, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("invalid redis url: %w", err)
	}

	rdb := redis.NewClient(opts)
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("failed to ping dragonfly: %w", err)
	}

	log.Info("✅  Successfully connected to Dragonfly")
	return &Client{rdb: rdb, log: log}, nil
}

// PublishTrade пушит сериализованный трейд в канал "hot_trades"
func (c *Client) PublishTrade(ctx context.Context, trade clickhouse.DbTrade) {
	data, err := json.Marshal(trade)
	if err != nil {
		c.log.Error("Failed to marshal trade for redis", zap.Error(err))
		return
	}

	// Отправляем в Pub/Sub
	if err := c.rdb.Publish(ctx, "hot_trades", data).Err(); err != nil {
		c.log.Error("Failed to publish to dragonfly", zap.Error(err))
	}
}

func (c *Client) PublishEvent(ctx context.Context, event map[string]interface{}) {
	data, err := json.Marshal(event)
	if err != nil {
		c.log.Error("Failed to marshal event for redis", zap.Error(err))
		return
	}
	if err := c.rdb.Publish(ctx, "hot_trades", data).Err(); err != nil {
		c.log.Error("Failed to publish event to dragonfly", zap.Error(err))
	}
}

// Сохраняет цену SOL в кэш на 15 минут
func (c *Client) SetSolPrice(ctx context.Context, price float64) error {
	return c.rdb.Set(ctx, "global:sol_price", price, 15*time.Minute).Err()
}

// Получает текущую цену SOL
func (c *Client) GetSolPrice(ctx context.Context) (float64, error) {
	return c.rdb.Get(ctx, "global:sol_price").Float64()
}

// Возвращает сырой инстанс Redis для кастомных команд
func (c *Client) Client() *redis.Client {
	return c.rdb
}

func (c *Client) Close() {
	if c.fh != nil {
		// Drain and flush the firehose buffer before tearing down the connection.
		c.fh.close()
	}
	if c.rdb != nil {
		c.log.Info("🔌  Closing Dragonfly connection")
		c.rdb.Close()
	}
}
