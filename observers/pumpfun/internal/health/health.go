package health

import (
	"encoding/json"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	sonar_observer "sonar-observer"

	"go.uber.org/zap"
)

// Server — HTTP-сервер для healthcheck.
//
// Два эндпоинта:
//   GET /health                — публичный, для Coolify (расширенный JSON, backward-compatible)
//   GET /internal/health-stats — защищённый Bearer токеном, для Core polling
//
// Bearer-проверка принимает ДВА токена:
//   1. HEALTH_INTERNAL_TOKEN — общий health-токен (его использует Core)
//   2. OBSERVER_API_KEY      — собственный токен сервиса (если он есть в env)
//
// Это даёт гибкость: можно дёргать через общий health-токен или через сервисный.
type Server struct {
	healthy          atomic.Bool
	errorsSinceStart atomic.Int64
	log              *zap.Logger
	started          time.Time
}

// ServiceHealth — единый контракт, зеркало TS-типа из @sonar/health.
// JSON-теги ОБЯЗАТЕЛЬНО camelCase, чтобы совпадать с TS-стороной.
type ServiceHealth struct {
	ServiceName        string `json:"serviceName"`
	ServiceDescription string `json:"serviceDescription"`
	Version            string `json:"version"`
	ServerTime         string `json:"serverTime"`
	StartedAt          string `json:"startedAt"`
	UptimeSec          int64  `json:"uptimeSec"`
	ErrorsSinceStart   int64  `json:"errorsSinceStart"`
}

const (
	serviceName        = "observer"
	serviceDescription = "Go observer — Helius WebSocket parser, event ingestion"
)

func NewServer(log *zap.Logger) *Server {
	s := &Server{
		log:     log,
		started: time.Now(),
	}
	s.healthy.Store(true)
	return s
}

// SetUnhealthy — вызывать при фатальной ошибке, после которой сервис мёртв.
// НЕ вызывать при реконнектах WS, временных ошибках RPC и т.д.
func (s *Server) SetUnhealthy(reason string) {
	s.healthy.Store(false)
	s.log.Error("💀 Service marked UNHEALTHY", zap.String("reason", reason))
}

// IsHealthy — текущее состояние.
func (s *Server) IsHealthy() bool {
	return s.healthy.Load()
}

// RecordError — публичный метод для инкремента error counter.
// Вызывается из logger hook и из мест, где мы знаем что это серверная ошибка.
// Использование atomic делает его безопасным для concurrent calls.
func (s *Server) RecordError() {
	s.errorsSinceStart.Add(1)
}

// snapshot — сборка ServiceHealth из текущего состояния.
func (s *Server) snapshot() ServiceHealth {
	now := time.Now()
	return ServiceHealth{
		ServiceName:        serviceName,
		ServiceDescription: serviceDescription,
		Version:            sonar_observer.Version,
		ServerTime:         now.UTC().Format(time.RFC3339),
		StartedAt:          s.started.UTC().Format(time.RFC3339),
		UptimeSec:          int64(now.Sub(s.started).Seconds()),
		ErrorsSinceStart:   s.errorsSinceStart.Load(),
	}
}

// Start запускает HTTP-сервер на указанном адресе (напр. ":9090").
// Блокирующий вызов — запускать в горутине.
func (s *Server) Start(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/internal/health-stats", s.handleInternalHealthStats)

	s.log.Info("💚 Health server listening", zap.String("addr", addr))
	return http.ListenAndServe(addr, mux)
}

// handleHealth — публичный liveness probe для Coolify.
// Намеренно отдаёт МИНИМУМ: только статус, без метрик и метаданных сервиса.
// Все детали (версия, ошибки, uptime) живут на защищённом /internal/health-stats.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if s.healthy.Load() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
		return
	}
	w.WriteHeader(http.StatusInternalServerError)
	_, _ = w.Write([]byte("UNHEALTHY"))
}

// handleInternalHealthStats — защищённый эндпоинт для Core polling.
// Принимает Bearer токен в Authorization header. Возвращает чистый ServiceHealth JSON.
func (s *Server) handleInternalHealthStats(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(r) {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(s.snapshot())
}

// checkAuth — двойная проверка: HEALTH_INTERNAL_TOKEN ИЛИ OBSERVER_API_KEY.
// Любой подходит. Если ни одного нет в env — отвергаем всё (fail-secure).
func (s *Server) checkAuth(r *http.Request) bool {
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		return false
	}

	const prefix = "Bearer "
	if len(authHeader) <= len(prefix) || authHeader[:len(prefix)] != prefix {
		return false
	}
	provided := authHeader[len(prefix):]

	healthToken := os.Getenv("HEALTH_INTERNAL_TOKEN")
	serviceToken := os.Getenv("OBSERVER_API_KEY")

	// fail-secure: если оба токена пустые — никого не пускаем
	if healthToken == "" && serviceToken == "" {
		return false
	}

	if healthToken != "" && provided == healthToken {
		return true
	}
	if serviceToken != "" && provided == serviceToken {
		return true
	}

	return false
}