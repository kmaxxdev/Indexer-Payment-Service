package webhook

import (
	"encoding/json"
	"net/http"
	"time"

	"sonar-observer/internal/storage/clickhouse"

	"go.uber.org/zap"
)

type Server struct {
	log     *zap.Logger
	batcher *clickhouse.BalanceBatcher
}

func NewServer(log *zap.Logger, batcher *clickhouse.BalanceBatcher) *Server {
	return &Server{log: log, batcher: batcher}
}

// HeliusWebhookPayload - структура, которую присылает Helius
type HeliusWebhookPayload []struct {
	Description     string `json:"description"`
	Type            string `json:"type"`
	Signature       string `json:"signature"`
	NativeTransfers []struct {
		FromUserAccount string `json:"fromUserAccount"`
		ToUserAccount   string `json:"toUserAccount"`
		Amount          int64  `json:"amount"` // Lamports
	} `json:"nativeTransfers"`
	TokenTransfers []struct {
		FromUserAccount string  `json:"fromUserAccount"`
		ToUserAccount   string  `json:"toUserAccount"`
		Mint            string  `json:"mint"`
		TokenAmount     float64 `json:"tokenAmount"`
	} `json:"tokenTransfers"`
	AccountData []struct {
		Account             string `json:"account"`
		NativeBalanceChange int64  `json:"nativeBalanceChange"`
		TokenBalanceChanges []struct {
			Mint           string `json:"mint"`
			RawTokenAmount struct {
				UiAmount float64 `json:"uiAmount"`
			} `json:"rawTokenAmount"`
		} `json:"tokenBalanceChanges"`
	} `json:"accountData"`
}

func (s *Server) HandleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload HeliusWebhookPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		s.log.Error("Failed to decode webhook payload", zap.Error(err))
		http.Error(w, "Bad request", http.StatusBadRequest)
		return
	}

	// Helius присылает данные массивом
	for _, tx := range payload {
		now := time.Now()

		// 1. Ищем изменения балансов для наших кошельков
		for _, acc := range tx.AccountData {

			// Мы не знаем абсолютный SOL баланс из AccountData (только Change).
			// НО! Helius Enhanced API позволяет настроить вебхук так, чтобы он присылал
			// точные PostBalances.

			// Для трансферов токенов мы берем абсолютное значение после транзакции:
			for _, tokenChange := range acc.TokenBalanceChanges {
				s.batcher.Push(clickhouse.DbBalance{
					Wallet:    acc.Account,
					Mint:      tokenChange.Mint,
					Balance:   tokenChange.RawTokenAmount.UiAmount,
					UpdatedAt: now,
				})
			}
		}

		// Логируем просто для понимания потока
		s.log.Debug("📥  Processed Webhook Tx", zap.String("signature", tx.Signature))
	}

	w.WriteHeader(http.StatusOK)
}

func (s *Server) Start(addr string) error {
	s.log.Info("🚀  Webhook server listening", zap.String("addr", addr))
	// Use a fresh ServeMux (not the default global mux) so Start is idempotent:
	// a supervised restart re-registers routes on a NEW mux instead of panicking
	// on "multiple registrations for /helius" against the process-wide default.
	mux := http.NewServeMux()
	mux.HandleFunc("/helius", s.HandleWebhook)
	return http.ListenAndServe(addr, mux)
}
