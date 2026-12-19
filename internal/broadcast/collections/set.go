package collections

import "sync"

type MutexSet struct {
	mu    sync.Mutex
	items map[int]bool
}

func NewMutexSet() *MutexSet {
	return &MutexSet{items: make(map[int]bool)}
}

func (m *MutexSet) HasValue(v int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.items[v]
	return ok
}

// Set sets the value if not present
// Returns false if the value was already present
func (m *MutexSet) Set(v int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.items[v]
	if ok {
		return false
	}
	m.items[v] = true
	return true
}

func (m *MutexSet) Items() []int {
	m.mu.Lock()
	defer m.mu.Unlock()
	items := make([]int, 0)
	for k, _ := range m.items {
		items = append(items, k)
	}
	return items
}
