package main

import (
	"encoding/json"
	"log"
	"strconv"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

const epoch = 1704067200000 // 2024-01-01 UTC in ms

const (
	seqBits  = 12
	nodeBits = 5
	dcBits   = 5
	tsBits   = 41

	nodeShift = seqBits                     // 12
	dcShift   = seqBits + nodeBits          // 17
	tsShift   = seqBits + nodeBits + dcBits // 22

	// seqMask  = (1 << seqBits) - 1  // 0xFFF
	nodeMask = (1 << nodeBits) - 1 // 0x1F
	dcMask   = (1 << dcBits) - 1
	tsMask   = (1 << tsBits) - 1
)

type ServerState struct {
	mu   sync.Mutex
	once sync.Once

	currTime int64
	currIdx  int // 0-4095
	serverID int64
}

func (ss *ServerState) GetNextID(n *maelstrom.Node) int64 {
	ss.once.Do(func() {
		id, err := strconv.Atoi(n.ID()[1:])
		if err != nil {
			log.Fatalf("bad node id %q: %v", n.ID(), err)
		}
		ss.serverID = int64(id)
	})

	ss.mu.Lock()
	defer ss.mu.Unlock()

	ts := time.Now().UnixMilli() - epoch
	if ts == ss.currTime {
		id := (ts&tsMask)<<tsShift + (0&dcMask)<<dcShift + (ss.serverID&nodeMask)<<nodeShift + int64(ss.currIdx)
		ss.currIdx++
		return id
	} else {
		ss.currTime = ts
		ss.currIdx = 0
		id := (ts&tsMask)<<tsShift + (0&dcMask)<<dcShift + (ss.serverID&nodeMask)<<nodeShift + int64(ss.currIdx)
		ss.currIdx++
		return id
	}
}

func main() {
	n := maelstrom.NewNode()
	ss := &ServerState{serverID: int64(getNodeID(n.ID()))}
	n.Handle("generate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		body["type"] = "generate_ok"
		body["id"] = strconv.FormatInt(ss.GetNextID(n), 10)
		return n.Reply(msg, body)
	})
	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}

// the assumption is node is n1, n2, n3
func getNodeID(nodeID string) int {
	val, _ := strconv.Atoi(nodeID[:])
	return val
}
