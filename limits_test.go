package main

import (
	"bytes"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"gologdb/store"
)

func TestTheServerWaitsForAConnectionBeyondItsMaximum(t *testing.T) {
	_, address := startServer(t, nil, func(l *limits) { l.maxConnections = 3 })
	first := login(t, address, nil, adminName, adminPassword)
	login(t, address, nil, adminName, adminPassword)
	login(t, address, nil, adminName, adminPassword)
	waiting := connect(t, address, nil)
	if err := waiting.send(helloFrame(adminName, adminPassword)); err != nil {
		t.Fatal(err)
	}
	waiting.socket.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if reply, err := waiting.receive(); err == nil {
		t.Fatalf("a fourth connection of at most three is answered with %q", reply)
	}
	first.socket.Close()
	waiting.socket.SetReadDeadline(time.Now().Add(5 * time.Second))
	waiting.reader.Reset(waiting.socket)
	if reply, err := waiting.receive(); err != nil || !bytes.Equal(reply, []byte{statusOK}) {
		t.Fatalf("after a connection ended the waiting one is answered with %q, %v", reply, err)
	}
}

func TestTheServerEndsAnIdleConnection(t *testing.T) {
	_, address := startServer(t, nil, func(l *limits) {
		l.authenticationDeadline, l.idleTimeout = 200*time.Millisecond, 400*time.Millisecond
	})
	for least, open := range map[time.Duration]func() *testClient{
		200 * time.Millisecond: func() *testClient { return connect(t, address, nil) },
		400 * time.Millisecond: func() *testClient { return login(t, address, nil, adminName, adminPassword) },
	} {
		idleConnection, start := open(), time.Now()
		idleConnection.requireEnd(t)
		if waited := time.Since(start); waited < least-50*time.Millisecond {
			t.Fatalf("the connection ended after %v, before its limit of %v", waited, least)
		}
	}
	// A partial first frame ends at the same deadline as an absent one.
	partial := connect(t, address, nil)
	partial.socket.Write([]byte{0, 0, 0, 20, protocolVersion})
	partial.requireEnd(t)
	// Each request starts the idle time again.
	busy := login(t, address, nil, adminName, adminPassword)
	for range 6 {
		time.Sleep(150 * time.Millisecond)
		busy.must(t, statusOK, []byte{operationListCredentials})
	}
}

func TestTheServerRefusesAFrameOverItsCapBeforeTheBodyArrives(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range 64 {
		c := connect(t, address, nil)
		c.socket.Write(uint32Bytes(maxHelloBytes + 1))
		if reply, err := c.receive(); err != nil || !bytes.Equal(reply, []byte{statusTooLarge}) {
			t.Fatalf("a first frame over its cap answers %q, %v", reply, err)
		}
		c.requireEnd(t)
		c = login(t, address, nil, adminName, adminPassword)
		c.socket.Write(uint32Bytes(maxRequestBytes + 1 + uint32(i)<<20))
		if reply, err := c.receive(); err != nil || !bytes.Equal(reply, []byte{statusTooLarge}) {
			t.Fatalf("a request frame over its cap answers %q, %v", reply, err)
		}
		c.requireEnd(t)
		// A frame at the cap whose body stays away costs the bytes that arrived.
		c = login(t, address, nil, adminName, adminPassword)
		c.socket.Write(append(uint32Bytes(maxRequestBytes), operationPut))
	}
	runtime.ReadMemStats(&after)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20 {
		t.Fatalf("192 frame headers that announce 64 MiB or more made the test's process allocate %d bytes", allocated)
	}
	c := newProject(t, address, nil, "one")
	largest := putRequest("k", strings.Repeat("v", maxRequestBytes-10))
	if len(largest) != maxRequestBytes {
		t.Fatalf("the test's largest frame holds %d bytes", len(largest))
	}
	c.must(t, statusOK, largest)
}

func TestTheServerCapsTheBytesOfAReply(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	capReplyBytes(t, address)
}

// capReplyBytes puts 20 values of 1 MiB under one project and requires every read to stop at the cap of 8 MiB of values.
func capReplyBytes(t *testing.T, address string) {
	c := newProject(t, address, nil, "one")
	var keys [][]byte
	var names []string
	megabyte := strings.Repeat("v", 1<<20)
	for i := range 20 {
		keys, names = append(keys, fmt.Appendf(nil, "k%02d", i)), append(names, fmt.Sprintf("k%02d", i))
		c.must(t, statusOK, putRequest(names[i], megabyte))
	}
	for _, flags := range []byte{0, flagReverse} {
		var listed []string
		after, resume, pages := "", byte(0), 0
		for more := true; more; pages++ {
			page := c.scan(t, "", flags|resume, after, everything)
			if size := len(strings.Join(page.values, "")); size < maxReplyBytes || size > maxReplyBytes+1<<20 {
				if page.more {
					t.Fatalf("a page with more behind it holds %d bytes of values", size)
				}
			}
			listed, more = append(listed, page.keys...), page.more
			after, resume = page.keys[len(page.keys)-1], flagResume
		}
		if flags == flagReverse {
			slices.Reverse(listed)
		}
		if !slices.Equal(listed, names) || pages != 3 {
			t.Fatalf("%d pages list %q", pages, listed)
		}
	}
	if page := c.scan(t, "", flagKeysOnly, "", everything); len(page.keys) != 20 || page.more {
		t.Fatalf("a keys-only scan lists %d keys with more as %v", len(page.keys), page.more)
	}
	answered := 0
	for requests := 0; answered < 20; requests++ {
		f := c.must(t, statusOK, encodeRequest(request{operation: operationMultiGet, keys: keys[answered:]}))
		more, count := f.byte(), int(f.uint32())
		if count != min(8, 20-answered) || (more == 1) != (answered+count < 20) || len(f.rest) != count*(13+1<<20) {
			t.Fatalf("a multi-get of %d keys answers %d with more as %d in %d bytes", 20-answered, count, more, len(f.rest))
		}
		answered += count
	}
}

// TestTheServerCapsTheBytesOfARangeScanReply pages through 20 values of a mebibyte by range scans
// that start after each page's last key, and requires the pages to list every key once.
func TestTheServerCapsTheBytesOfARangeScanReply(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	c := newProject(t, address, nil, "one")
	var names []string
	megabyte := strings.Repeat("v", 1<<20)
	for i := range 20 {
		names = append(names, fmt.Sprintf("k%02d", i))
		c.must(t, statusOK, putRequest(names[i], megabyte))
	}
	for _, flags := range []byte{0, flagReverse} {
		var listed []string
		after, resume, pages := "", byte(0), 0
		for more := true; more; pages++ {
			page, _ := c.rangeScan(t, "k03", "k18", flags|resume, after, everything)
			listed, more = append(listed, page.keys...), page.more
			after, resume = page.keys[len(page.keys)-1], flagResume
		}
		if flags == flagReverse {
			slices.Reverse(listed)
		}
		if !slices.Equal(listed, names[3:18]) || pages != 2 {
			t.Fatalf("%d pages list %q", pages, listed)
		}
	}
}

// TestARangeDeleteRemovesAtMostTheCap puts five keys more than the cap into a project's range and
// deletes it in calls that start after the last deleted key.
func TestARangeDeleteRemovesAtMostTheCap(t *testing.T) {
	s, address := startServer(t, nil, keepLimits)
	c := newProject(t, address, nil, "one")
	other := newProject(t, address, nil, "two")
	other.must(t, statusOK, putRequest("k", "kept"))
	// The cap is the number that docs/limits.md states.
	const documentedCap = 100_000
	total := documentedCap + 5
	if err := s.store.Update(func(transaction *store.Transaction) error {
		for i := range total {
			transaction.Put(fmt.Appendf(nil, "pone\x00k%06d", i), nil)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	first := c.deleteRange(t, "", "", everything)
	if first.deleted != documentedCap || !first.more || first.last != fmt.Sprintf("k%06d", documentedCap-1) {
		t.Fatalf("the first call returns %+v", first)
	}
	second := c.deleteRange(t, first.last+"\x00", "", everything)
	if second.deleted != 5 || second.more || second.sequence != first.sequence+1 {
		t.Fatalf("the second call returns %+v after %+v", second, first)
	}
	if count := c.must(t, statusOK, countRequest("", groupingNone, 0)).uint64(); count != 0 {
		t.Fatalf("the project holds %d keys", count)
	}
	if value, _, _ := other.get(t, "k"); value != "kept" {
		t.Fatal("the other project lost its key")
	}
}

func TestTheServerEndsAConnectionAtAMalformedFrame(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	newProject(t, address, nil, "one")
	for broken, body := range malformedRequests {
		for _, name := range []string{"one", adminName} {
			c := login(t, address, nil, name, map[string]string{"one": "one password", adminName: adminPassword}[name])
			// The valid request before the malformed one is answered first.
			if err := c.send([]byte{operationListCredentials}); err != nil {
				t.Fatal(err)
			}
			if reply, err := c.call(body); err != nil || len(reply) == 0 || reply[0] == statusMalformed {
				t.Fatalf("the request before %s answers %q, %v", broken, reply, err)
			}
			if reply, err := c.receive(); err != nil || !bytes.Equal(reply, []byte{statusMalformed}) {
				t.Fatalf("%s answers %q, %v", broken, reply, err)
			}
			c.requireEnd(t)
		}
	}
	// A malformed frame behind pipelined writes is answered after them.
	c := login(t, address, nil, "one", "one password")
	c.socket.Write(slices.Concat(uint32Bytes(11), putRequest("k", "v"), uint32Bytes(11), putRequest("k", "w"), uint32Bytes(1), []byte{9}, uint32Bytes(11), putRequest("k", "x")))
	for _, expected := range []byte{statusOK, statusOK, statusMalformed} {
		if reply, err := c.receive(); err != nil || reply[0] != expected {
			t.Fatalf("a frame of the pipeline answers %q, %v, and the test expects the status %d", reply, err, expected)
		}
	}
	c.requireEnd(t)
	if value, _, _ := login(t, address, nil, "one", "one password").get(t, "k"); value != "w" {
		t.Fatalf("the writes before the malformed frame leave k as %q", value)
	}
	for broken, frame := range map[string][]byte{
		"an empty first frame":                 {},
		"a first frame without a password":     appendBytes([]byte{protocolVersion}, []byte("one")),
		"a first frame with a byte at its end": append(helloFrame("one", "one password"), 0),
	} {
		if reply := attempt(t, address, frame); !bytes.Equal(reply, []byte{statusMalformed}) {
			t.Fatalf("%s answers %q", broken, reply)
		}
	}
	for _, version := range []byte{0, 2, 255} {
		frame := helloFrame("one", "one password")
		frame[0] = version
		c := connect(t, address, nil)
		if reply, err := c.call(frame); err != nil || !bytes.Equal(reply, []byte{statusUnsupportedVersion, protocolVersion}) {
			t.Fatalf("the protocol version %d answers %q, %v", version, reply, err)
		}
		c.requireEnd(t)
	}
}

func TestStreamChunksAreWholeRecordsUnderTheLimit(t *testing.T) {
	_, address := startPrimary(t, nil, func(l *limits) { l.streamChunkBytes = 200 })
	c := newProject(t, address, nil, "one")
	c.must(t, statusOK, putRequest("small", "v"))
	c.must(t, statusOK, putRequest("large", strings.Repeat("x", 5000)))
	follower := login(t, address, nil, replicationName, replicationPassword)
	var collected []byte
	for {
		var tail []byte
		if len(collected) > 0 {
			tail = collected[len(collected)-headerBytes:]
		}
		_, _, _, _, data := streamed(t, follower, 0, uint64(len(collected)), tail)
		if len(data) == 0 {
			break
		}
		if len(data) > 200 && len(data) < 5000 {
			t.Fatalf("a chunk of %d bytes exceeds the limit of 200 and is not one record of the large put", len(data))
		}
		collected = append(collected, data...)
	}
	if want := bytes.Count(collected, []byte("xxxxxxxx")); want < 600 {
		t.Fatalf("the chunks add up to %d bytes, which lack the large value", len(collected))
	}
}

func TestTheStreamTakesFourReadsAtOnce(t *testing.T) {
	s, address := startPrimary(t, nil, keepLimits)
	newProject(t, address, nil, "one")
	for range concurrentStreamReads {
		s.streamReads <- struct{}{}
	}
	follower := login(t, address, nil, replicationName, replicationPassword)
	if err := follower.send(streamRequest(0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	follower.socket.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if reply, err := follower.receive(); err == nil {
		t.Fatalf("a stream request answered %q while the four slots were held", reply)
	}
	follower.reader.Reset(follower.socket)
	<-s.streamReads
	follower.socket.SetReadDeadline(time.Now().Add(5 * time.Second))
	if reply, err := follower.receive(); err != nil || reply[0] != statusOK {
		t.Fatalf("after a slot was free the request answered %q, %v", reply, err)
	}
}
