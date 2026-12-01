package eventdispatch

import "sync"

// Blackboard is the key/value store events and dispatchers share. It is
// safe for concurrent use. Values may be of any type.
type Blackboard struct {
	mu   sync.RWMutex
	data map[string]any
}

// NewBlackboard returns an empty Blackboard.
func NewBlackboard() *Blackboard {
	return &Blackboard{data: map[string]any{}}
}

// Get returns the value for key, and whether it is set.
func (b *Blackboard) Get(key string) (any, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	v, ok := b.data[key]
	return v, ok
}

// Set sets key to value.
func (b *Blackboard) Set(key string, value any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[key] = value
}

// Delete removes key.
func (b *Blackboard) Delete(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.data, key)
}

// Update replaces key's value with fn(old, ok), atomically with respect
// to every other Blackboard operation. fn must not call back into the
// Blackboard.
func (b *Blackboard) Update(key string, fn func(old any, ok bool) any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	old, ok := b.data[key]
	b.data[key] = fn(old, ok)
}

// GetOrSet returns key's value, first setting it to create() if it is
// unset, atomically.
func (b *Blackboard) GetOrSet(key string, create func() any) any {
	b.mu.Lock()
	defer b.mu.Unlock()
	if v, ok := b.data[key]; ok {
		return v
	}
	v := create()
	b.data[key] = v
	return v
}

// MustGet returns key's value, or nil if it is unset.
func (b *Blackboard) MustGet(key string) any {
	v, _ := b.Get(key)
	return v
}
