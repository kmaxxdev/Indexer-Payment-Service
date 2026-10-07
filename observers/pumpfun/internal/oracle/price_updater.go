package oracle

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"go.uber.org/zap"
	"sonar-observer/internal/broker/dragonfly"
	"sonar-observer/internal/resilience"
)

type PriceUpdater struct {
	df           *dragonfly.Client
	log          *zap.Logger
	defaultPrice float64
	httpClient   *http.Client
}

func NewPriceUpdater(df *dragonfly.Client, log *zap.Logger, defaultPrice float64) *PriceUpdater {
	if defaultPrice <= 0 {
		defaultPrice = 85.0 // Fallback
	}
	return &PriceUpdater{
		df:           df,
		log:          log,
		defaultPrice: defaultPrice,
		httpClient:   &http.Client{Timeout: 5 * time.Second},
	}
}

func (p *PriceUpdater) Start(ctx context.Context) {
	// Первый запрос сразу при старте
	p.updatePrice(ctx)

	ticker := time.NewTicker(10 * time.Minute)
	go func() {
		defer resilience.Recover(p.log, "oracle.priceUpdater")
		for {
			select {
			case <-ctx.Done():
				p.log.Info("🛑 Stopping Oracle worker")
				ticker.Stop()
				return
			case <-ticker.C:
				p.updatePrice(ctx)
			}
		}
	}()
}

type priceSource struct {
	name string
	fn   func(ctx context.Context, c *http.Client) (float64, error)
}

func fetchBinance(ctx context.Context, c *http.Client) (float64, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET",
		"https://api.binance.com/api/v3/ticker/price?symbol=SOLUSDT", nil)
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("status %d", resp.StatusCode)
	}
	var r struct {
		Price string `json:"price"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return 0, err
	}
	p, err := strconv.ParseFloat(r.Price, 64)
	if err != nil || p <= 0 {
		return 0, fmt.Errorf("invalid price")
	}
	return p, nil
}

func fetchCoinGecko(ctx context.Context, c *http.Client) (float64, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET",
		"https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd", nil)
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("status %d", resp.StatusCode)
	}
	var r struct {
		Solana struct {
			USD float64 `json:"usd"`
		} `json:"solana"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return 0, err
	}
	if r.Solana.USD <= 0 {
		return 0, fmt.Errorf("invalid price")
	}
	return r.Solana.USD, nil
}

func (p *PriceUpdater) updatePrice(ctx context.Context) {
	sources := []priceSource{
		{"Binance", fetchBinance},
		{"CoinGecko", fetchCoinGecko},
	}

	var price float64
	var lastErr error

	for _, src := range sources {
		v, err := src.fn(ctx, p.httpClient)
		if err != nil {
			p.log.Warn("price source failed",
				zap.String("source", src.name), zap.Error(err))
			lastErr = err
			continue
		}
		price = v
		p.log.Debug("💰 price fetched", zap.String("source", src.name), zap.Float64("price", v))
		break
	}

	if price <= 0 {
		p.log.Warn("⚠️ all price sources failed, falling back to cache",
			zap.Error(lastErr))
		cachedPrice, cacheErr := p.df.GetSolPrice(ctx)
		if cacheErr == nil && cachedPrice > 0 {
			price = cachedPrice
		} else {
			price = p.defaultPrice
		}
	}

	if price > 0 {
		if err := p.df.SetSolPrice(ctx, price); err != nil {
			p.log.Error("Failed to update SOL price in Dragonfly", zap.Error(err))
		}
	}
}
