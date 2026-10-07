package wallet

import (
	"sync"
)

// Filter хранит список наших кошельков в оперативной памяти для O(1) поиска
type Filter struct {
	mu      sync.RWMutex
	wallets map[string]struct{} // Используем struct{} для экономии памяти (0 байт)
}

func NewFilter() *Filter {
	return &Filter{
		wallets: make(map[string]struct{}),
	}
}

// Add добавляет новые кошельки в фильтр
func (f *Filter) Add(pubkeys ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, pk := range pubkeys {
		f.wallets[pk] = struct{}{}
	}
}

// ReplaceAll полностью заменяет список кошельков (полезно при "reload_all")
func (f *Filter) ReplaceAll(pubkeys []string) {
	newWallets := make(map[string]struct{}, len(pubkeys))
	for _, pk := range pubkeys {
		newWallets[pk] = struct{}{}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.wallets = newWallets
}

// Contains проверяет, принадлежит ли кошелек нам
func (f *Filter) Contains(pubkey string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, exists := f.wallets[pubkey]
	return exists
}

// Count возвращает количество отслеживаемых кошельков
func (f *Filter) Count() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.wallets)
}
