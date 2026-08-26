// This is a very interesting problem! I like it ^_^
//
// To this problem
// - My original implementation is to have a single key in seqkv and all nodes follow CAS
// - This is a canonical design problem when network lost. For example, seqkv update succeeded -> response lost -> node retry. Concretely seqkv state starting from 3, with delta 4, becomes 10 on the 2nd retry. And the correct is 7
// - The right implementation is "single-writer" design where seqkv manages a state for a single node and CAS. The old value is always last written wrt a single node (writer)
//
// Other thoughts
// - The challenge page also mentions "pn-counter", short for "positive-negative counter". This is another design that doesn't require coordination and purely on gossip.
// - The algo is every node maintaining 2 states, positive for add + negative for subtract. {p: v1, n: v2} -> res: p - n. Furthermore, every node maintains a global map of {n1: {p: v1, n: v2}, n2: {p: v1, n: v2}, ... } and gossip to get converge eventually
// - The growing number acts as a seq number never goes back, surviving network lost or reordering

package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()
	seqkv := maelstrom.NewSeqKV(n)

	n.Handle("add", func(msg maelstrom.Message) error {
		var body struct {
			Type  string `json:"type"`
			Delta int    `json:"delta"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		backoff := 100 * time.Millisecond
		var rpcErr *maelstrom.RPCError
		for {
			readCtx, readCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			currVal, readError := seqkv.ReadInt(readCtx, n.ID())
			readCancel()
			if readError != nil {
				// RPCError with KeyDoesNotExist -> Set "cnt" = 0. otherwise retry
				if errors.As(readError, &rpcErr) && rpcErr.Code == maelstrom.KeyDoesNotExist {
					casCtx, casCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
					casError := seqkv.CompareAndSwap(casCtx, n.ID(), 0, body.Delta, true)
					casCancel()
					if casError == nil {
						break
					}
				}
			} else {
				newVal := currVal + body.Delta
				casCtx, casCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				casError := seqkv.CompareAndSwap(casCtx, n.ID(), currVal, newVal, false)
				casCancel()
				if casError == nil {
					break
				}
			}
			time.Sleep(backoff)
			backoff = min(backoff*2, 2*time.Second) // cap backoff to 2s
		}
		return n.Reply(msg, map[string]any{"type": "add_ok"})
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		var body struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		vals := make([]int, len(n.NodeIDs()))
		var wg sync.WaitGroup
		for i, nodeID := range n.NodeIDs() {
			wg.Add(1)

			go func(idx int, nodeID string) {
				defer wg.Done()

				backoff := 100 * time.Millisecond
				for {
					readCtx, readCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
					currVal, readError := seqkv.ReadInt(readCtx, nodeID)
					readCancel()
					if readError == nil {
						vals[i] = currVal
						break
					}
					time.Sleep(backoff)
					backoff = min(backoff*2, 2*time.Second) // cap backoff to 2s
				}
			}(i, nodeID)
		}
		wg.Wait()
		res := 0
		for i := 0; i < len(vals); i++ {
			res += vals[i]
		}
		return n.Reply(msg, map[string]any{"type": "read_ok", "value": res})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
