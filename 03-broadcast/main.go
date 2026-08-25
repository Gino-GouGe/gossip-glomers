package main

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type ServerState struct {
	data      map[int]struct{}
	neighbors []string

	mu sync.Mutex
}

func main() {
	n := maelstrom.NewNode()
	ss := ServerState{
		data: make(map[int]struct{}),
	}

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		var body struct {
			Type    string `json:"type"`
			Message int    `json:"message"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		ss.mu.Lock()
		message := body.Message
		if _, exists := ss.data[message]; exists {
			log.Printf("[broadcast][Duplicated] Message %v on node %v is duplicated\n", message, n.ID())
			ss.mu.Unlock()
			return n.Reply(msg, map[string]any{"type": "broadcast_ok"})
		}

		ss.data[message] = struct{}{}
		log.Printf("[server state] For currNode %v, neighbors are %v\n", n.ID(), ss.neighbors)
		for _, neighbor := range ss.neighbors {
			log.Printf("[broadcast][Sending] For currNode %v. Message %v is sending to neighbor %v\n", n.ID(), message, neighbor)
			if neighbor == n.ID() {
				continue
			}

			go func(m int, nb string) {
				backoff := 200 * time.Millisecond
				for {
					ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
					_, err := n.SyncRPC(ctx, nb, body)
					cancel()
					if err == nil {
						return
					}
					time.Sleep(backoff)
					backoff = min(backoff*2, 2*time.Second) // cap it
				}
			}(message, neighbor)

		}
		ss.mu.Unlock()
		return n.Reply(msg, map[string]any{"type": "broadcast_ok"})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		ss.mu.Lock()
		defer ss.mu.Unlock()

		res := make([]int, len(ss.data))
		i := 0
		for k := range ss.data {
			res[i] = k
			i++
		}
		body["type"] = "read_ok"
		body["messages"] = res
		return n.Reply(msg, body)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		var body struct {
			Topology map[string][]string `json:"topology"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		ss.mu.Lock()
		defer ss.mu.Unlock()

		ss.neighbors = body.Topology[n.ID()]
		return n.Reply(msg, map[string]any{"type": "topology_ok"})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
