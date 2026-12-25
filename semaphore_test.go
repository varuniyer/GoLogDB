package main

import (
	"strings"
	"testing"
	"time"
)

func TestALargeAcquireWaitsAheadOfLaterOnes(t *testing.T) {
	shared := newByteSemaphore(4 * semaphoreUnit)
	held := shared.acquire(1)
	order := make(chan int, 2)
	for _, bytes := range []int{4 * semaphoreUnit, semaphoreUnit} {
		go func() { order <- shared.acquire(bytes) }()
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case units := <-order:
		t.Fatalf("an acquire of %d units returned while the semaphore was full", units)
	default:
	}
	shared.release(held)
	if units := <-order; units != 4 {
		t.Fatalf("the first acquire to return holds %d units", units)
	}
	shared.release(4)
	shared.release(<-order)
	if units := shared.acquire(64 * semaphoreUnit); units != 4 {
		t.Fatalf("an acquire over the limit holds %d units", units)
	}
}

func TestLargeFramesWaitForTheirSemaphoreAndSmallOnesPass(t *testing.T) {
	server, address := startServer(t, nil, keepLimits)
	writer := newProject(t, address, nil, "one")
	other := login(t, address, nil, "one", "one password")
	large := strings.Repeat("v", 2*semaphoreUnit)
	writer.must(t, statusOK, putRequest("large", large))
	for name, full := range map[string]struct {
		shared  byteSemaphore
		request []byte
	}{"write": {server.requestSemaphore, putRequest("large", large)}, "scan": {server.replySemaphore, scanRequest("", 0, "", everything)}} {
		units := full.shared.acquire(maxRequestBytes + semaphoreBytes)
		writer.socket.SetDeadline(time.Now().Add(10 * time.Second))
		if err := writer.send(full.request); err != nil {
			t.Fatal(err)
		}
		writer.socket.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, err := writer.receive(); err == nil {
			t.Fatalf("a large %s is answered while its semaphore is full", name)
		}
		other.must(t, statusOK, putRequest("small", "v"))
		full.shared.release(units)
		writer.socket.SetReadDeadline(time.Now().Add(10 * time.Second))
		writer.reader.Reset(writer.socket)
		if reply, err := writer.receive(); err != nil || reply[0] != statusOK {
			t.Fatalf("a large %s answers %v", name, err)
		}
	}
}

func TestAStalledLargeFrameLosesItsSemaphore(t *testing.T) {
	server, address := startServer(t, nil, func(serverLimits *limits) { serverLimits.stallTimeout = 200 * time.Millisecond })
	stalled := newProject(t, address, nil, "one")
	stalled.socket.Write(append(uint32Bytes(maxRequestBytes), make([]byte, 2*largeBytes)...))
	stalled.requireEnd(t)
	for range 100 {
		if len(server.requestSemaphore.held) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("a stalled frame still holds %d units", len(server.requestSemaphore.held))
}
