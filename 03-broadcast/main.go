package main

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type ServerState struct {
	data      map[int]struct{}
	sending   map[int]map[string]bool // track per message sending state for neighbors
	neighbors []string

	mu sync.Mutex
}

func main() {
	n := maelstrom.NewNode()
	ss := ServerState{
		data:    make(map[int]struct{}),
		sending: make(map[int]map[string]bool),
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
			// fmt.Printf("[broadcast][Duplicated] Message %v on node %v is duplicated\n", message, n.ID())
			b := make(map[string]any)
			b["type"] = "broadcast_ok"
			ss.mu.Unlock()
			return n.Reply(msg, b)
		}

		ss.data[message] = struct{}{}
		ss.sending[message] = make(map[string]bool)
		for _, neighbor := range n.NodeIDs() {
			if neighbor == n.ID() {
				continue
			}
			ss.sending[message][neighbor] = true

			go func(m int, nb string) {

				for {
					ss.mu.Lock()
					isPending, _ := ss.sending[m][nb]
					// fmt.Printf("[broadcast] Message %v. Node %v sending to %v. Status isPending is %v\n", m, n.ID(), nb, isPending)
					if !isPending {
						// fmt.Printf("[broadcast] Sending finished. Message %v. Node %v sending to %v", m, n.ID(), nb)
						ss.mu.Unlock()
						break
					}
					ss.mu.Unlock()

					// don't held lock sending RPC
					n.RPC(nb, body, func(msg maelstrom.Message) error {
						var body map[string]any
						if err := json.Unmarshal(msg.Body, &body); err != nil {
							return err
						}

						ss.mu.Lock()
						if body["type"] == "broadcast_ok" {
							if _, ok := ss.sending[m]; !ok {
								ss.mu.Unlock()
								return nil
							}

							ss.sending[m][nb] = false
							cnt := 0
							for _, v := range ss.sending[m] {
								if !v {
									cnt++
								}
							}
							if cnt == len(ss.sending[m]) {
								delete(ss.sending, m)
							}
						}
						ss.mu.Unlock()
						return nil
					})

					time.Sleep(20 * time.Millisecond)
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
		ss.neighbors = body.Topology[n.ID()]
		ss.mu.Unlock()
		return n.Reply(msg, map[string]any{"type": "topology_ok"})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
