// Implementation of snowflake id.
//  1. ts only occupy 41 bits -> 2.2 x 10 ^ 12 ms -> 70 years from 1970. => Need an offset
//  2. datacenter is marked as 00000 in this implementation
//  3. for 1 machine within 1ms -> there are a total of 4096 ids. When exceeds -> throw an error as rate limiting
package main

import (
	"encoding/json"
	"fmt"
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

func (ss *ServerState) GetNextID(n *maelstrom.Node) (int64, error) {
	ss.once.Do(func() {
		// the assumption is node is n1, n2, n3
		id, err := strconv.Atoi(n.ID()[1:])
		if err != nil {
			log.Fatalf("bad node id %q: %v", n.ID(), err)
		}
		ss.serverID = int64(id)
	})

	ss.mu.Lock()
	defer ss.mu.Unlock()

	ts := time.Now().UnixMilli() - epoch
	// 1. 41-bit Overflow Check
	if ts > tsMask {
		return 0, fmt.Errorf("snowflake timestamp overflow: elapsed time %d ms exceeds 41 bits (%d ms max)", ts, tsMask)
	}
	if ts < ss.currTime {
		ts = ss.currTime
	}
	var id int64
	if ts == ss.currTime {
		// 2. 4096 overflow
		if ss.currIdx == 1<<seqBits {
			// overflow detected
			return 0, fmt.Errorf("snowflake seq %v overflow within 1 ms:", 1<<seqBits)
		}
	} else {
		ss.currTime = ts
		ss.currIdx = 0
	}
	id = (ts&tsMask)<<tsShift | (0&dcMask)<<dcShift | (ss.serverID&nodeMask)<<nodeShift | int64(ss.currIdx)
	ss.currIdx++
	return id, nil
}

func main() {
	n := maelstrom.NewNode()
	ss := &ServerState{}
	n.Handle("generate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		body["type"] = "generate_ok"
		id, error := ss.GetNextID(n)
		if error == nil {
			body["id"] = strconv.FormatInt(id, 10)
			return n.Reply(msg, body)
		}
		return n.Reply(msg, map[string]any{"type": "generate_failed", "error": error.Error()})
	})
	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
