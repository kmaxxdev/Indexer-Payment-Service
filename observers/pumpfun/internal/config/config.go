package config

import (
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

type Config struct {
	Env                    string
	HeliusWSURL            string
	HeliusAPIKey           string
	ClickHouseURL          string
	RabbitMQURL            string
	DragonflyURL           string
	DatabaseURL            string
	DefaultSolPrice        float64
	ClickHouseMigrationURL string
	HealthPort             string

	// Shared-indexer seam. Mode splits the observer into a shared market-data
	// plane (ingest → BUS firehose/oracle + ClickHouse) and a per-terminal
	// tenant plane (projector → APP hot_trades/wallet:tok + tenant Postgres).
	// Default "all" keeps the single-instance behavior unchanged.
	//   all       — today's wiring: Helius → CH + BUS firehose + oracle AND tenant side-effects.
	//   ingest     — Helius → CH + BUS firehose + oracle only. No tenant projection.
	//   projector  — consumes BUS firehose → APP hot_trades + tenant Postgres. No Helius/CH.
	Mode string
	// BusDragonflyURL is the shared "bus" Dragonfly carrying fh:*/global:sol_price.
	// Defaults to DragonflyURL so at N=1 (bus==app) nothing changes.
	BusDragonflyURL string
	// ProjectorGroup namespaces the projector's firehose consumer group so
	// multiple per-terminal projectors each get their own copy of the stream.
	ProjectorGroup string

	// Firehose: full unfiltered trade/event stream for the PNL service.
	FirehoseEnabled      bool
	FirehoseTradesStream string
	FirehoseEventsStream string
	FirehoseMaxLen       int64
	FirehoseEventsMaxLen int64
}

func MustLoad() *Config {
	_ = godotenv.Load("../../.env", ".env")

	// DragonflyURL is the per-terminal APP plane; BusDragonflyURL defaults to it
	// so a single deployment (bus==app) behaves exactly as before.
	dragonflyURL := getEnv("DRAGONFLY_URL", "redis://localhost:9514")

	return &Config{
		Env:                    getEnv("ENV", "development"),
		HeliusWSURL:            getEnv("HELIUS_WS_URL", "wss://mainnet.helius-rpc.com/?api-key="),
		HeliusAPIKey:           getEnv("HELIUS_API_KEY", ""),
		ClickHouseURL:          getEnv("CLICKHOUSE_URL", "clickhouse://default:@localhost:9000/default"),
		RabbitMQURL:            getEnv("RABBIT_URL", "amqp://localhost:5672"),
		DragonflyURL:           dragonflyURL,
		Mode:                   getEnv("OBSERVER_MODE", "all"),
		BusDragonflyURL:        getEnv("BUS_DRAGONFLY_URL", dragonflyURL),
		ProjectorGroup:         getEnv("OBSERVER_PROJECTOR_GROUP", "observer-projector"),
		DatabaseURL:            getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/public"),
		DefaultSolPrice:        getEnvFloat("DEFAULT_SOLUSD_PRICE", 85.0),
		ClickHouseMigrationURL: getEnv("CLICKHOUSE_MIGRATION_URL", "clickhouse://default:@localhost:9000/default?x-multi-statement=true"),
		HealthPort:             normalizePort(getEnv("HEALTH_PORT", ":9090")),

		FirehoseEnabled:      getEnvBool("FIREHOSE_ENABLED", true),
		FirehoseTradesStream: getEnv("FIREHOSE_STREAM_TRADES", "fh:trades"),
		FirehoseEventsStream: getEnv("FIREHOSE_STREAM_EVENTS", "fh:events"),
		FirehoseMaxLen:       getEnvInt64("FIREHOSE_MAXLEN", 5_000_000),
		FirehoseEventsMaxLen: getEnvInt64("FIREHOSE_EVENTS_MAXLEN", 100_000),
	}
}

// SafeHeliusKey маскирует API ключ
func (c *Config) SafeHeliusKey() string {
	if len(c.HeliusAPIKey) < 8 {
		return "***"
	}
	return c.HeliusAPIKey[:4] + "..." + c.HeliusAPIKey[len(c.HeliusAPIKey)-4:]
}

// Хелпер для строк
func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return fallback
}

// Хелпер для Float
func getEnvFloat(key string, fallback float64) float64 {
	if valueStr, exists := os.LookupEnv(key); exists {
		if val, err := strconv.ParseFloat(valueStr, 64); err == nil {
			return val
		}
	}
	return fallback
}

// Bool env helper: accepts "true"/"1"/"false"/"0" etc. via strconv.ParseBool.
func getEnvBool(key string, fallback bool) bool {
	if valueStr, exists := os.LookupEnv(key); exists {
		if val, err := strconv.ParseBool(valueStr); err == nil {
			return val
		}
	}
	return fallback
}

// Int64 env helper.
func getEnvInt64(key string, fallback int64) int64 {
	if valueStr, exists := os.LookupEnv(key); exists {
		if val, err := strconv.ParseInt(valueStr, 10, 64); err == nil {
			return val
		}
	}
	return fallback
}

func normalizePort(port string) string {
	if port != "" && port[0] != ':' {
		return ":" + port
	}
	return port
}
