package main

import (
	"net"
	"sync/atomic"
)

// byteCounts holds the bytes that the connections of one run moved below TLS.
type byteCounts struct {
	sent, received atomic.Int64
}

type countingConnection struct {
	net.Conn
	counts *byteCounts
}

func (counting countingConnection) Read(payload []byte) (int, error) {
	n, err := counting.Conn.Read(payload)
	counting.counts.received.Add(int64(n))
	return n, err
}

func (counting countingConnection) Write(payload []byte) (int, error) {
	n, err := counting.Conn.Write(payload)
	counting.counts.sent.Add(int64(n))
	return n, err
}
