package token

import "sync"

type Filter struct {
	mu     sync.RWMutex
	tokens map[string]struct{}
}

func NewFilter() *Filter {
	return &Filter{
		tokens: make(map[string]struct{}),
	}
}

func (f *Filter) Add(mints ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range mints {
		f.tokens[m] = struct{}{}
	}
}

func (f *Filter) Remove(mints ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range mints {
		delete(f.tokens, m)
	}
}

func (f *Filter) Contains(mint string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, exists := f.tokens[mint]
	return exists
}
