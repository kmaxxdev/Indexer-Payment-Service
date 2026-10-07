package ws

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"
	"sonar-observer/internal/resilience"
)

// SeenSignatures — потокобезопасный страж дубликатов транзакций.
//
// ЗАЧЕМ: Solana LogsSubscribe умеет ПЕРЕПРОИГРЫВАТЬ недавние логи после
// реконнекта/бэкфилла (client.go реконнектится "с нуля" при любом обрыве).
// Один и тот же signature тогда декодируется повторно и попадает И в батч
// ClickHouse, И в Dragonfly-канал hot_trades — NestJS дважды инкрементит PNL.
//
// Этот guard стоит на ЕДИНОЙ точке входа (processLogs), поэтому одной проверкой
// дедупятся оба пути сразу: прямой батч PumpFun-трейда и очередь резолвера
// PumpSwap (она тоже наполняется только из processLogs).
//
// ОКНО: 30 минут. Реплей после реконнекта укладывается в секунды-минуты, но
// берём с запасом на серию обрывов. Память ограничена: фоновый prune раз в
// минуту выкидывает протухшие записи, так что map не растёт безгранично —
// его размер ~= число уникальных сигнатур за последние 30 минут.
type SeenSignatures struct {
	mu     sync.Mutex
	seen   map[string]int64 // signature -> unixNano время первого появления
	window time.Duration
	log    *zap.Logger
}

const (
	// dedupWindow — насколько долго подавляем повторную сигнатуру.
	dedupWindow = 30 * time.Minute
	// dedupPruneInterval — частота фоновой чистки протухших записей.
	dedupPruneInterval = 1 * time.Minute
)

// NewSeenSignatures создаёт страж и запускает фоновый prune-loop,
// который живёт до отмены ctx (см. Start).
func NewSeenSignatures(log *zap.Logger) *SeenSignatures {
	return &SeenSignatures{
		seen:   make(map[string]int64, 100_000),
		window: dedupWindow,
		log:    log,
	}
}

// Seen атомарно проверяет-и-помечает сигнатуру.
// Возвращает true, если она УЖЕ встречалась в пределах окна (дубликат).
// Для новой сигнатуры (или протухшей) — помечает текущим временем и
// возвращает false.
func (s *SeenSignatures) Seen(signature string) bool {
	now := time.Now().UnixNano()
	cutoff := now - int64(s.window)

	s.mu.Lock()
	defer s.mu.Unlock()

	if ts, ok := s.seen[signature]; ok && ts >= cutoff {
		return true
	}
	s.seen[signature] = now
	return false
}

// prune выкидывает записи старше окна. Вызывается по таймеру.
func (s *SeenSignatures) prune() int {
	cutoff := time.Now().UnixNano() - int64(s.window)

	s.mu.Lock()
	defer s.mu.Unlock()

	deleted := 0
	for sig, ts := range s.seen {
		if ts < cutoff {
			delete(s.seen, sig)
			deleted++
		}
	}
	return deleted
}

// Start запускает фоновую чистку до отмены ctx.
func (s *SeenSignatures) Start(ctx context.Context) {
	go func() {
		defer resilience.Recover(s.log, "dedup.pruneLoop")
		ticker := time.NewTicker(dedupPruneInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if n := s.prune(); n > 0 {
					s.log.Debug("🧹 Dedup prune", zap.Int("expired", n))
				}
			}
		}
	}()
}
