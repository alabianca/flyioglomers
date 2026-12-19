package main

import (
	"context"
	"encoding/json"
	"errors"
	"glomers/internal/broadcast"
	"glomers/internal/broadcast/collections"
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
	Broadcast broadcast.Broadcast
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

type broadcastServer struct {
	n           *maelstrom.Node
	seen        *collections.MutexSet
	mqueue      *collections.MutexQueue
	wake        chan struct{}
	broadcaster chan broadcast.Broadcast
	jobs        chan broadcast.Broadcast
	results     chan BroadcastResult
	topology    *Topology
}

func newBroadcastServer(n *maelstrom.Node) *broadcastServer {
	return &broadcastServer{
		n:           n,
		seen:        collections.NewMutexSet(),
		mqueue:      collections.NewMutexQueue(),
		wake:        make(chan struct{}, 1),
		broadcaster: make(chan broadcast.Broadcast),
		jobs:        make(chan broadcast.Broadcast),
		results:     make(chan BroadcastResult),
		topology:    &Topology{},
	}
}

func (s *broadcastServer) notify() {
	select {
	case s.wake <- struct{}{}: // send signal to the consumer
	default: // don't block
	}
}

func main() {
	n := maelstrom.NewNode()
	s := newBroadcastServer(n)

	n.Handle("broadcast", s.handleBroadcast)
	n.Handle("read", s.handleRead)
	n.Handle("topology", s.handleTopology)

	go s.forwardLoop(context.Background())

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}

func (s *broadcastServer) handleBroadcast(msg maelstrom.Message) error {
	var body map[string]any
	if err := json.Unmarshal(msg.Body, &body); err != nil {
		return err
	}
	message := broadcast.BroadcastMessage{
		Value: int(body["message"].(float64)),
	}
	if s.seen.Set(message.Value) {
		s.mqueue.Enqueue(message)
		s.notify()
	}
	//mqueue <- message
	return s.n.Reply(msg, map[string]any{
		"type": "broadcast_ok",
	})
}

func (s *broadcastServer) handleRead(msg maelstrom.Message) error {
	var body map[string]any
	if err := json.Unmarshal(msg.Body, &body); err != nil {
		return err
	}
	body["type"] = "read_ok"
	body["messages"] = s.seen.Items()
	return s.n.Reply(msg, body)
}

func (s *broadcastServer) handleTopology(msg maelstrom.Message) error {
	var body TopologyMessage
	if err := json.Unmarshal(msg.Body, &body); err != nil {
		return err
	}
	me := s.n.ID()
	t := body.Topology
	ng, ok := t[me]
	if !ok {
		return errors.New("invalid topology")
	}

	s.topology.SetNeighbors(ng)
	// notify the consumer here. Handles edge case
	// where messages arrive before topology is known and then no more
	// messages arrive
	s.notify()
	return s.n.Reply(msg, map[string]string{
		"type": "topology_ok",
	})
}

func (s *broadcastServer) forwardLoop(ctx context.Context) {
	// pull messagess off the broadcast queue
	// Main responsibility is to keep track of messages we have seen
	// and if a new message is received, we dispatch it to the broadcaster
	go func() {
		for range s.wake {
			// keep buffering messages in mqueue
			// if we don't have neighbors yet
			if len(s.topology.GetNeighbors()) == 0 {
				continue
			}
			// drain messages
			for {
				m, ok := s.mqueue.Dequeue()
				if !ok {
					// queue is empty so we break and wait
					// for the next wake signal
					break
				}
				s.broadcaster <- broadcast.Broadcast{Message: m, To: s.topology.GetNeighbors()}
			}
		}
	}()

	// broadcaster: main responsibility is to dispatch
	// the message to an available worker
	go func() {
		for {
			select {
			case m, ok := <-s.broadcaster:
				if !ok {
					continue
				}
				// each worker sends to a single destination
				for _, v := range m.To {
					s.jobs <- broadcast.Broadcast{Message: m.Message, To: []string{v}}
				}
			}
		}
	}()
	// start the workers (3 workers)
	go func() {
		var wg sync.WaitGroup
		for w := 1; w <= 3; w++ {
			wg.Add(1)
			go worker(ctx, &wg, s.n, s.jobs, s.results)
		}
	}()

	// process results. re-queue failed broadcasts
	go func() {
		for r := range s.results {
			if r.Acked {
				continue
			}
			s.broadcaster <- r.Broadcast
		}
	}()
}

func worker(ctx context.Context, wg *sync.WaitGroup, node *maelstrom.Node, job <-chan broadcast.Broadcast, result chan<- BroadcastResult) {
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
			err := node.RPC(dest, map[string]any{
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

			if err != nil {
				result <- BroadcastResult{Broadcast: msg, Acked: false}
			}

		}
	}
}
