package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// districtEnv is the district a per-district projector is scoped to. Empty ⇒ all districts
// (shared projector / isolation off). Set OBSERVER_DISTRICT_ID to track one district's wallets.
func districtEnv() string { return os.Getenv("OBSERVER_DISTRICT_ID") }

type Client struct {
	Pool *pgxpool.Pool
	log  *zap.Logger
}

func New(ctx context.Context, dsn string, log *zap.Logger) (*Client, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping postgres: %w", err)
	}

	log.Info("✅  Successfully connected to PostgreSQL")
	return &Client{Pool: pool, log: log}, nil
}

// LoadAllWallets выгружает все активные кошельки из базы Prisma
func (c *Client) LoadAllWallets(ctx context.Context) ([]string, error) {
	query := `SELECT "publicKey" FROM "user-wallet" WHERE "deletedAt" IS NULL`
	args := []any{}
	if d := districtEnv(); d != "" {
		query += ` AND "districtId" = $1`
		args = append(args, d)
	}

	rows, err := c.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query failed: %w", err)
	}
	defer rows.Close()

	var pubkeys []string
	for rows.Next() {
		var pk string
		if err := rows.Scan(&pk); err != nil {
			return nil, err
		}
		pubkeys = append(pubkeys, pk)
	}

	return pubkeys, nil
}

// LoadWalletsPaged выгружает кошельки пачками (Pagination)
func (c *Client) LoadWalletsPaged(ctx context.Context, limit, offset int) ([]string, error) {
	where := `"deletedAt" IS NULL`
	args := []any{limit, offset}
	if d := districtEnv(); d != "" {
		where += ` AND "districtId" = $3`
		args = append(args, d)
	}
	query := `SELECT "publicKey" FROM "user-wallet" WHERE ` + where +
		` ORDER BY "createdAt" ASC LIMIT $1 OFFSET $2`

	rows, err := c.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query failed: %w", err)
	}
	defer rows.Close()

	var pubkeys []string
	for rows.Next() {
		var pk string
		if err := rows.Scan(&pk); err == nil {
			pubkeys = append(pubkeys, pk)
		}
	}
	return pubkeys, nil
}

// SaveNewToken пишет новый токен (из CreateEvent) в БД.
// Если он уже был создан в админке (DRAFT), то ON CONFLICT обновит его до LAUNCHED.
func (c *Client) SaveNewToken(ctx context.Context, mint, name, symbol, creator, genesisTx, standard string, isMayhem, isCashback bool, uri, quoteMint string) error {

	// Пакуем всё, что не влезло в стандартные колонки, в JSONB
	metadataMap := map[string]interface{}{
		"isMayhemMode":      isMayhem,
		"isCashbackEnabled": isCashback,
		"uri":               uri,
		"metadataFetched":   false,
	}
	// quoteMint присутствует только у не-SOL (USDC) пар; для SOL не засоряем.
	if quoteMint != "" {
		metadataMap["quoteMint"] = quoteMint
	}
	metadataJSON, _ := json.Marshal(metadataMap)

	query := `
        INSERT INTO "solana-tokens" (id, mint, name, symbol, platform, standard, status, creator, "genesisTx", metadata, "updatedAt")
        VALUES (gen_random_uuid(), $1, $2, $3, 'PUMPFUN'::"TokenPlatform", $4::"TokenStandard", 'LAUNCHED'::"TokenStatus", $5, $6, $7, NOW())
        ON CONFLICT (mint) DO UPDATE SET
            status = CASE
                WHEN "solana-tokens".status = 'MIGRATED'::"TokenStatus" THEN 'MIGRATED'::"TokenStatus"
                ELSE 'LAUNCHED'::"TokenStatus"
            END,
            platform = CASE
                WHEN "solana-tokens".status = 'MIGRATED'::"TokenStatus" THEN "solana-tokens".platform
                ELSE 'PUMPFUN'::"TokenPlatform"
            END,
            standard = EXCLUDED.standard,
            creator = CASE
                WHEN "solana-tokens".creator IS NOT NULL THEN "solana-tokens".creator
                ELSE EXCLUDED.creator
            END,
            "genesisTx" = CASE
                WHEN "solana-tokens"."genesisTx" IS NOT NULL THEN "solana-tokens"."genesisTx"
                ELSE EXCLUDED."genesisTx"
            END,
            metadata = EXCLUDED.metadata,
            "updatedAt" = NOW()
    `
	_, err := c.Pool.Exec(ctx, query, mint, name, symbol, standard, creator, genesisTx, metadataJSON)
	return err
}

// UpdateTokenMigration переводит статус в MIGRATED и привязывает poolAddress
func (c *Client) UpdateTokenMigration(ctx context.Context, mint, poolAddress string) error {
	query := `
		UPDATE "solana-tokens"
		SET status = 'MIGRATED'::"TokenStatus", platform = 'PUMPSWAP'::"TokenPlatform", "poolAddress" = $1, "updatedAt" = NOW()
		WHERE mint = $2
	`
	_, err := c.Pool.Exec(ctx, query, poolAddress, mint)
	return err
}

// GetMintByPool ищет mint-адрес по адресу пула (Fallback для in-memory кэша)
func (c *Client) GetMintByPool(ctx context.Context, poolAddress string) (string, error) {
	var mint string
	query := `SELECT mint FROM "solana-tokens" WHERE "poolAddress" = $1 LIMIT 1`

	err := c.Pool.QueryRow(ctx, query, poolAddress).Scan(&mint)
	if err != nil {
		if err == pgx.ErrNoRows {
			return "", nil // Токен не найден, возвращаем пустоту без ошибки
		}
		return "", err
	}
	return mint, nil
}

func (c *Client) Close() {
	if c.Pool != nil {
		c.log.Info("🔌  Closing PostgreSQL connection")
		c.Pool.Close()
	}
}
