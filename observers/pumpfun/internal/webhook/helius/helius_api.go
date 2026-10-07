package webhook

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"

	"go.uber.org/zap"
)

// Обновление Helius Webhook API
func UpdateHeliusWebhook(apiKey, webhookID, targetURL string, wallets []string, log *zap.Logger) error {
	// Helius API URL
	url := fmt.Sprintf("https://api.helius.xyz/v0/webhooks/%s?api-key=%s", webhookID, apiKey)

	// Формируем payload для обновления (Helius требует указывать тип транзакций и адреса)
	payload := map[string]interface{}{
		"webhookURL":       targetURL,
		"transactionTypes": []string{"ANY"},
		"accountAddresses": wallets,
		"webhookType":      "enhanced", // Обязательно enhanced для парсинга балансов
	}

	jsonData, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequest(http.MethodPut, url, bytes.NewBuffer(jsonData))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("helius API returned status: %d", resp.StatusCode)
	}

	log.Info("🌐  Successfully synced wallets with Helius Webhook", zap.Int("count", len(wallets)))
	return nil
}
