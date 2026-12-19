package collections

import (
	"glomers/internal/broadcast"
	"sync"
)

type MutexQueue struct {
	mu    sync.Mutex
	items []broadcast.BroadcastMessage
}

func NewMutexQueue() *MutexQueue {
	return &MutexQueue{}
}

func (q *MutexQueue) Enqueue(item broadcast.BroadcastMessage) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = append(q.items, item)
}

func (q *MutexQueue) Dequeue() (broadcast.BroadcastMessage, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var zero broadcast.BroadcastMessage

	if len(q.items) == 0 {
		return zero, false
	}

	item := q.items[0]
	q.items = q.items[1:]
	return item, true
}
