package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type broadcastedMessage struct {
	sent  bool
	value int
	id    int
}

type BroadcastResult struct {
	Broadcast Broadcast
	Acked     bool
}

type TopologyMessage struct {
	Type     string              `json:"type"`
	Topology map[string][]string `json:"topology"`
}

type Topology struct {
	mu        sync.Mutex
	Neighbors []string
}

func (t *Topology) SetNeighbors(n []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Neighbors = n
}

func (t *Topology) GetNeighbors() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Neighbors
}

type BroadcastMessage struct {
	Value int
}

type Broadcast struct {
	Message BroadcastMessage
	To      []string
}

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

type MutexQueue struct {
	mu    sync.Mutex
	items []BroadcastMessage
}

func NewMutexQueue() *MutexQueue {
	return &MutexQueue{}
}

func (q *MutexQueue) Enqueue(item BroadcastMessage) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = append(q.items, item)
}

func (q *MutexQueue) Dequeue() (BroadcastMessage, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var zero BroadcastMessage

	if len(q.items) == 0 {
		return zero, false
	}

	item := q.items[0]
	q.items = q.items[1:]
	return item, true
}

func main() {
	n := maelstrom.NewNode()
	seen := NewMutexSet()
	//mqueue := make(chan BroadcastMessage)
	mqueue := NewMutexQueue()
	wake := make(chan struct{}, 1)
	broadcaster := make(chan Broadcast)
	jobs := make(chan Broadcast)
	results := make(chan BroadcastResult)
	topology := &Topology{}

	notify := func() {
		select {
		case wake <- struct{}{}: // send signal to the consumer
		default: // don't block
		}
	}

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		message := BroadcastMessage{
			Value: int(body["message"].(float64)),
		}
		if seen.Set(message.Value) {
			mqueue.Enqueue(message)
			notify()
		}
		//mqueue <- message
		return n.Reply(msg, map[string]any{
			"type": "broadcast_ok",
		})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		body["type"] = "read_ok"
		body["messages"] = seen.Items()
		return n.Reply(msg, body)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		var body TopologyMessage
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}
		me := n.ID()
		t := body.Topology
		ng, ok := t[me]
		if !ok {
			return errors.New("invalid topology")
		}

		topology.SetNeighbors(ng)
		// notify the consumer here. Handles edge case
		// where messages arrive before topology is known and then no more
		// messages arrive
		notify()
		return n.Reply(msg, map[string]string{
			"type": "topology_ok",
		})
	})

	// pull messagess off the broadcast queue
	// Main responsibility is to keep track of messages we have seen
	// and if a new message is received, we dispatch it to the broadcaster
	go func() {
		for range wake {
			// keep buffering messages in mqueue
			// if we don't have neighbors yet
			if len(topology.GetNeighbors()) == 0 {
				continue
			}
			// drain messages
			for {
				m, ok := mqueue.Dequeue()
				if !ok {
					// queue is empty so we break and wait
					// for the next wake signal
					break
				}
				broadcaster <- Broadcast{Message: m, To: topology.GetNeighbors()}
			}
		}
	}()

	// broadcaster: main responsibility is to dispatch
	// the message to an available worker
	go func() {
		for {
			select {
			case m, ok := <-broadcaster:
				if !ok {
					continue
				}
				// each worker sends to a single destination
				for _, v := range m.To {
					jobs <- Broadcast{Message: m.Message, To: []string{v}}
				}
			}
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// start the workers (3 workers)
	go func() {
		var wg sync.WaitGroup
		for w := 1; w <= 3; w++ {
			wg.Add(1)
			go worker(ctx, &wg, n, jobs, results)
		}
	}()

	// process results. re-queue failed broadcasts
	go func() {
		for r := range results {
			if r.Acked {
				continue
			}
			broadcaster <- r.Broadcast
		}
	}()

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}

func worker(ctx context.Context, wg *sync.WaitGroup, node *maelstrom.Node, job <-chan Broadcast, result chan<- BroadcastResult) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-job:
			if !ok {
				return
			}

			if len(msg.To) == 0 {
				continue
			}
			dest := msg.To[0]
			node.RPC(dest, map[string]any{
				"type": "broadcast",
				//"msg_id":  msg.Message.ID,
				"message": msg.Message.Value,
			}, func(m maelstrom.Message) error {
				var body map[string]any
				if err := json.Unmarshal(m.Body, &body); err != nil {
					result <- BroadcastResult{Broadcast: msg, Acked: false}
					return err
				}
				if body["type"] != "broadcast_ok" {
					result <- BroadcastResult{Broadcast: msg, Acked: false}
					return nil
				}
				result <- BroadcastResult{Broadcast: msg, Acked: true}
				return nil
			})

		}
	}
}
