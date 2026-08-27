package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

const (
	CONTEXT_TIMEOUT  = 500 * time.Millisecond
	INIT_EXP_BACKOFF = 500 * time.Millisecond
	CAP_EXP_BACKOFF  = 2 * time.Second
)

type ServerState struct {
	data map[int]*int

	mu sync.Mutex
}

type OpRes struct {
	Name string
	Key  int
	Val  *int
}

func (op OpRes) MarshalJSON() ([]byte, error) {
	return json.Marshal([3]any{op.Name, op.Key, op.Val})
}

func (op *OpRes) UnmarshalJSON(data []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw) != 3 {
		return fmt.Errorf("micro-op has %d elements, want 3", len(raw))
	}
	if err := json.Unmarshal(raw[0], &op.Name); err != nil {
		return err
	}
	if err := json.Unmarshal(raw[1], &op.Key); err != nil {
		return err
	}
	return json.Unmarshal(raw[2], &op.Val)
}

func main() {
	n := maelstrom.NewNode()
	ss := ServerState{data: make(map[int]*int)}

	n.Handle("txn", func(msg maelstrom.Message) error {
		var body struct {
			Type string  `json:"type"`
			Txn  []OpRes `json:"txn"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		ss.mu.Lock()
		defer ss.mu.Unlock()

		var syncOps []OpRes
		for i := range body.Txn {
			op := &body.Txn[i]
			switch op.Name {
			case "r":
				op.Val = ss.data[op.Key]
			case "w":
				ss.data[op.Key] = op.Val
				// create a deep copy of the operations to avoid ops being garbage collected
				syncOps = append(syncOps, OpRes{Name: op.Name, Key: op.Key, Val: op.Val})
			}
		}

		// sync to other nodes
		for i := 0; i < len(n.NodeIDs()) && len(syncOps) > 0; i++ {
			neighbor := n.NodeIDs()[i]
			if neighbor == n.ID() {
				continue
			}

			go func(node string, syncOps []OpRes) {
				backoff := INIT_EXP_BACKOFF
				for {
					ctx, cancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
					_, rpcError := n.SyncRPC(ctx, node, map[string]any{"type": "sync", "txn": syncOps})
					cancel()
					if rpcError == nil {
						return
					}

					time.Sleep(backoff)
					backoff = min(backoff*2, CAP_EXP_BACKOFF)
				}
			}(neighbor, syncOps)
		}

		return n.Reply(msg, map[string]any{"type": "txn_ok", "txn": body.Txn})
	})

	n.Handle("sync", func(msg maelstrom.Message) error {
		// all the txns in sync are guaranteed to be write
		var body struct {
			Type string  `json:"type"`
			Txn  []OpRes `json:"txn"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		ss.mu.Lock()
		defer ss.mu.Unlock()

		for i := range body.Txn {
			op := body.Txn[i]
			switch op.Name {
			case "w":
				ss.data[op.Key] = op.Val
			}
		}
		return n.Reply(msg, map[string]any{"type": "sync_ok"})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
