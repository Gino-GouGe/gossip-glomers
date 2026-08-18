package main

import (
	"fmt"
	"os"
	"strconv"
)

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

func main() {
	id, err := strconv.ParseInt(os.Args[1], 10, 64)
	if err != nil {
		fmt.Println("usage: decode <id>")
		os.Exit(1)
	}

	// ts := (id >> tsShift) & tsMask
	fmt.Printf("binary: %064b\n", id)
	// fmt.Printf("ts:   %d (%s)\n", ts, time.UnixMilli(ts+epoch).UTC())
	fmt.Printf("dc:   %d\n", (id>>dcShift)&dcMask)
	fmt.Printf("node: %d\n", (id>>nodeShift)&nodeMask)
	fmt.Printf("seq:  %d\n", id&((1<<12)-1))
}
