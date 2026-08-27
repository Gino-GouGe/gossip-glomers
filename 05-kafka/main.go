// There are 2 options to achieve this challenge

// Option 1 (current implementation)
// - Control plane: coordination service for monotonic offset for a given key
// - Data plane: logs in the node. For a given key, logs are spread to all nodes
// - Safety: Control plane offsets are not guaranteed contiguous because CAS offset (control plane) and log (data plane) are not atomic
//
// Data flow:
// - 1. Node is free to accept incoming logs
// - 2. Query the offset from coordination service for a given key
// - 3. Increment the offset and do CAS for the same key.
//   - 3.1 If CAS succeeded -> valid operation and append the log
//   - 3.2 If CAS failed -> invalid operation and retry to 2
// This design is not good in terms of
// - Big CAS operations
// - For every single key, need scatter-gather

// Option 2 (kafka implementation)
// - Control plane: coordination service to determine key range map to a node
// - Data plane: logs in the node. For a given key, logs are all in the same node. Also need a last seq number to distinguish for a given key and a given node. Also need a max.in.flight to avoid network reordering
// - Safety: monotonic seq number guarantee retry safety
//
// Data flow:
// - 1. Node accept a message and if not belongs to curr node, forward to the correct node with a monotonic stable id. The forwarding node should be retrying forever
// - 2. Append logs and update last seq number. Offset is just log index
// - 3. Read is fan-out to all node
//
// Both don't solve
// - Data loss when completely lost the node -> replication

package main

import (
	"context"
	"encoding/json"
	"errors"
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

type Entry struct {
	Idx, Val int
}

// Entry goes over the wire as [idx, val] rather than {"Idx":..,"Val":..}.
// Last 2 testcases are having ~480 keys and RPC carries the whole log. The
// maelstrom node reads stdin with a default bufio.Scanner (64KiB max line),
// so the compact form keeps those messages well under the limit.
func (e Entry) MarshalJSON() ([]byte, error) {
	return json.Marshal([2]int{e.Idx, e.Val})
}

func (e *Entry) UnmarshalJSON(data []byte) error {
	var pair [2]int
	if err := json.Unmarshal(data, &pair); err != nil {
		return err
	}
	e.Idx, e.Val = pair[0], pair[1]
	return nil
}

type LogState struct {
	log []Entry
}

type ServerState struct {
	data map[string]*LogState

	mu sync.Mutex
}

func main() {
	n := maelstrom.NewNode()
	linkv := maelstrom.NewLinKV(n)
	ss := ServerState{
		data: make(map[string]*LogState),
	}

	n.Handle("send", func(msg maelstrom.Message) error {
		var body struct {
			Type string `json:"type"`
			Key  string `json:"key"`
			Msg  int    `json:"msg"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		key, val := body.Key, body.Msg
		var rpcErr *maelstrom.RPCError
		var newOffset int
		backoff := INIT_EXP_BACKOFF
		for {
			readCtx, readCancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
			keyOffset := fmt.Sprintf("offset-%v", key)
			lastOffset, readError := linkv.ReadInt(readCtx, keyOffset)
			readCancel()
			if readError != nil {
				if errors.As(readError, &rpcErr) && rpcErr.Code == maelstrom.KeyDoesNotExist {
					casCtx, casCancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
					casError := linkv.CompareAndSwap(casCtx, keyOffset, 0, 1, true)
					casCancel()
					if casError == nil {
						newOffset = 1
						// logState.log = append(logState.log, Entry{idx: logState.offset, val: val})
						break
					}
				}
			} else {
				casCtx, casCancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
				casError := linkv.CompareAndSwap(casCtx, keyOffset, lastOffset, lastOffset+1, false)
				casCancel()
				if casError == nil {
					newOffset = lastOffset + 1
					// logState.log = append(logState.log, Entry{idx: logState.offset, val: val})
					break
				}
			}
			time.Sleep(backoff)
			backoff = min(backoff*2, CAP_EXP_BACKOFF)
		}

		ss.mu.Lock()
		defer ss.mu.Unlock()

		logState, exists := ss.data[key]
		if !exists {
			logState = &LogState{}
		}
		// msg can be out-of-order, so need to fix to add into the right position
		logState.log = append(logState.log, Entry{Idx: newOffset, Val: val})
		ss.data[key] = logState
		return n.Reply(msg, map[string]any{"type": "send_ok", "offset": newOffset})
	})

	n.Handle("poll", func(msg maelstrom.Message) error {
		var body struct {
			Type    string         `json:"type"`
			Offsets map[string]int `json:"offsets"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// simplified version for 2 nodes scatter-gather
		var otherNodeBody struct {
			Type string             `json:"type"`
			Msgs map[string][]Entry `json:"msgs"`
		}
		var msgsFromOtherNode map[string][]Entry
		for _, neighbor := range n.NodeIDs() {
			if neighbor == n.ID() {
				continue
			}

			for {
				ctx, cancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
				otherNodeMsg, rpcError := n.SyncRPC(ctx, neighbor, map[string]any{"type": "poll_local", "offsets": body.Offsets})
				cancel()
				if rpcError != nil {
					continue
				}
				if err := json.Unmarshal(otherNodeMsg.Body, &otherNodeBody); err != nil {
					continue
				}

				msgsFromOtherNode = otherNodeBody.Msgs
				break
			}
			break
		}

		ss.mu.Lock()
		defer ss.mu.Unlock()

		msgsFromLocal := make(map[string][]Entry)
		for k, offset := range body.Offsets {
			kData, exists := ss.data[k]
			if !exists {
				continue
			}

			for _, entry := range kData.log {
				if entry.Idx >= offset {
					msgsFromLocal[k] = append(msgsFromLocal[k], entry)
				}
			}
		}

		// merge
		res := make(map[string][][]int)
		for k, msgs := range msgsFromLocal {
			// k only exists in 1 node
			if _, exists := msgsFromOtherNode[k]; !exists {
				for _, msg := range msgs {
					res[k] = append(res[k], []int{msg.Idx, msg.Val})
				}
			} else {
				i, j := 0, 0
				otherMsgs := msgsFromOtherNode[k]
				for i < len(msgs) || j < len(otherMsgs) {
					if j >= len(otherMsgs) || (i < len(msgs) && msgs[i].Idx < otherMsgs[j].Idx) {
						res[k] = append(res[k], []int{msgs[i].Idx, msgs[i].Val})
						i++
					} else {
						res[k] = append(res[k], []int{otherMsgs[j].Idx, otherMsgs[j].Val})
						j++
					}
				}
			}
		}
		for k, msgs := range msgsFromOtherNode {
			// k only exists in 1 node
			if _, exists := msgsFromLocal[k]; !exists {
				for _, msg := range msgs {
					res[k] = append(res[k], []int{msg.Idx, msg.Val})
				}
			}
		}
		return n.Reply(msg, map[string]any{"type": "poll_ok", "msgs": res})
	})

	// RPC handler to return all msgs in current node
	n.Handle("poll_local", func(msg maelstrom.Message) error {
		var body struct {
			Type    string         `json:"type"`
			Offsets map[string]int `json:"offsets"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		ss.mu.Lock()
		defer ss.mu.Unlock()

		res := make(map[string][]Entry)
		for k, offset := range body.Offsets {
			kData, exists := ss.data[k]
			if !exists {
				continue
			}

			for _, entry := range kData.log {
				if entry.Idx >= offset {
					res[k] = append(res[k], entry)
				}
			}
		}
		return n.Reply(msg, map[string]any{"type": "poll_local_ok", "msgs": res})
	})

	n.Handle("commit_offsets", func(msg maelstrom.Message) error {
		var body struct {
			Type    string         `json:"type"`
			Offsets map[string]int `json:"offsets"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		var wg sync.WaitGroup
		for k, offset := range body.Offsets {
			wg.Add(1)

			go func(k string, offset int) {
				defer wg.Done()

				var rpcErr *maelstrom.RPCError
				for {
					keyClientCommitIdx := fmt.Sprintf("clientCommitIdx-%v", k)
					readCtx, readCancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
					lastClientCommitIdx, readError := linkv.ReadInt(readCtx, keyClientCommitIdx)
					readCancel()
					if readError != nil {
						if errors.As(readError, &rpcErr) && rpcErr.Code == maelstrom.KeyDoesNotExist {
							casCtx, casCancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
							casError := linkv.CompareAndSwap(casCtx, keyClientCommitIdx, 0, offset, true)
							casCancel()
							if casError == nil {
								return
							}
						}
					} else {
						if offset <= lastClientCommitIdx {
							return
						}

						casCtx, casCancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
						casError := linkv.CompareAndSwap(casCtx, keyClientCommitIdx, lastClientCommitIdx, offset, false)
						casCancel()
						if casError == nil {
							return
						}
					}
				}
			}(k, offset)
		}
		wg.Wait()
		return n.Reply(msg, map[string]any{"type": "commit_offsets_ok"})
	})

	n.Handle("list_committed_offsets", func(msg maelstrom.Message) error {
		var body struct {
			Type string   `json:"type"`
			Keys []string `json:"keys"`
		}
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		type kv struct {
			k string
			v int
		}
		slots := make([]kv, len(body.Keys))
		var wg sync.WaitGroup
		for i, k := range body.Keys {
			wg.Add(1)

			go func(i int, k string) {
				defer wg.Done()

				var rpcErr *maelstrom.RPCError
				for {
					keyClientCommitIdx := fmt.Sprintf("clientCommitIdx-%v", k)
					readCtx, readCancel := context.WithTimeout(context.Background(), CONTEXT_TIMEOUT)
					lastClientCommitIdx, readError := linkv.ReadInt(readCtx, keyClientCommitIdx)
					readCancel()
					if readError == nil {
						slots[i] = kv{k: k, v: lastClientCommitIdx}
						return
					}
					if errors.As(readError, &rpcErr) && rpcErr.Code == maelstrom.KeyDoesNotExist {
						return
					}
					// log.Printf("[list_committed_offsets] error %v", readError.Error())
				}
			}(i, k)
		}

		wg.Wait()
		res := make(map[string]int)
		for _, kv := range slots {
			if kv.k == "" {
				continue
			}
			res[kv.k] = kv.v
		}
		return n.Reply(msg, map[string]any{"type": "list_committed_offsets_ok", "offsets": res})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
