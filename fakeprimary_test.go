package main

import (
	"bufio"
	"encoding/binary"
	"net"
	"sync"
	"testing"

	"gologdb/store"
)

// A scriptedPrimary accepts connections in a loop and serves each on its own goroutine. It answers the login, answers each
// stream request with the reply that its function returns, and records each request.
type scriptedPrimary struct {
	address  string
	mutex    sync.Mutex
	requests []request
}

// streamAnswer is a stream reply without data, at the log's end, followed by extra bytes.
func streamAnswer(sequence uint64, extra ...byte) []byte {
	reply := binary.BigEndian.AppendUint32([]byte{statusOK, store.LogData}, 0)
	reply = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(reply, 0), sequence)
	return append(appendBytes(reply, nil), extra...)
}

func startScriptedPrimary(t *testing.T, reply func(r request) []byte) *scriptedPrimary {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &scriptedPrimary{address: listener.Addr().String()}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			socket, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer socket.Close()
				reader := bufio.NewReader(socket)
				send := func(body []byte) {
					socket.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...))
				}
				if _, _, err := readFrame(reader, maxHelloBytes, nil); err != nil {
					return
				}
				send([]byte{statusOK})
				for {
					body, _, err := readFrame(reader, maxRequestBytes, nil)
					if err != nil {
						return
					}
					r, defined := decodeRequest(body)
					if !defined {
						return
					}
					p.mutex.Lock()
					p.requests = append(p.requests, r)
					p.mutex.Unlock()
					send(reply(r))
				}
			}()
		}
	}()
	return p
}

func (p *scriptedPrimary) received() []request {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]request(nil), p.requests...)
}
