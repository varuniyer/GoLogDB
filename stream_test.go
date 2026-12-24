package main

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"GoLogDB/store"
)

const replicationPassword = "the replication password"

// startPrimary serves a new store, over TLS when encryption is set, that admits replicas.
func startPrimary(t *testing.T, encryption *tls.Config, adjust func(*limits)) (runningServer *server, address string) {
	t.Helper()
	runningServer, address = startServer(t, encryption, adjust)
	admitReplicas(t, runningServer)
	return runningServer, address
}

func admitReplicas(t *testing.T, runningServer *server) {
	t.Helper()
	hash, err := hashPassword(replicationPassword)
	if err != nil {
		t.Fatal(err)
	}
	check, err := readPasswordHash(hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := runningServer.admitReplication(check, []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}); err != nil {
		t.Fatal(err)
	}
}

// streamed sends a stream request and returns the reply's fields.
func streamed(t *testing.T, client *testClient, segment uint32, offset uint64, tail []byte) (state byte, replySegment uint32, size, sequence uint64, data []byte) {
	t.Helper()
	frameFields := client.must(t, statusOK, streamRequest(segment, offset, tail))
	state, replySegment, size, sequence, data = frameFields.byte(), frameFields.uint32(), frameFields.uint64(), frameFields.uint64(), frameFields.bytes()
	if !frameFields.whole || len(frameFields.rest) != 0 {
		t.Fatal("a stream reply has another shape than the protocol's")
	}
	return state, replySegment, size, sequence, data
}

func TestStreamAnswersTheThreeStates(t *testing.T) {
	primary, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	for i := range 5 {
		client.must(t, statusOK, putRequest(fmt.Sprint("k", i), "v"))
	}
	replicaClient := login(t, address, nil, replicationName, replicationPassword)
	state, segment, size, sequence, data := streamed(t, replicaClient, 0, 0, nil)
	position, _ := primary.store.LogPosition()
	if state != store.LogData || segment != 0 || int64(size) != position.Size || sequence != position.Sequence || int64(len(data)) != position.Size {
		t.Fatalf("the first request returned state %d, segment %d, size %d, sequence %d, and %d bytes", state, segment, size, sequence, len(data))
	}
	tail := data[len(data)-headerBytes:]
	for name, ask := range map[string]struct {
		segment uint32
		offset  uint64
		tail    []byte
		state   byte
	}{
		"another tail":           {0, size, make([]byte, headerBytes), store.LogDiverged},
		"an offset past the end": {0, size + 1, tail, store.LogDiverged},
		"an offset above 2^63":   {0, 1 << 63, tail, store.LogDiverged},
		"a later segment":        {2, 0, nil, store.LogDiverged},
	} {
		if got, _, _, _, rest := streamed(t, replicaClient, ask.segment, ask.offset, ask.tail); got != ask.state || len(rest) != 0 {
			t.Errorf("%s: state %d with %d bytes, and the test expects %d", name, got, len(rest), ask.state)
		}
	}
}

// headerBytes is the size of a record's header, which a stream request's tail holds.
const headerBytes = 12

func TestStreamWaitsForANewCommit(t *testing.T) {
	_, address := startPrimary(t, nil, func(serverLimits *limits) { serverLimits.streamWait = 3 * time.Second })
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("a", "1"))
	replicaClient := login(t, address, nil, replicationName, replicationPassword)
	_, _, size, _, data := streamed(t, replicaClient, 0, 0, nil)
	tail := data[len(data)-headerBytes:]
	// A request at the end of the log answers when a commit arrives, long before the wait ends.
	go func() {
		time.Sleep(200 * time.Millisecond)
		client.must(t, statusOK, putRequest("b", "2"))
	}()
	start := time.Now()
	state, _, grown, _, more := streamed(t, replicaClient, 0, size, tail)
	if waited := time.Since(start); state != store.LogData || len(more) == 0 || grown <= size || waited < 150*time.Millisecond || waited > 2*time.Second {
		t.Fatalf("the request answered state %d with %d bytes after %v", state, len(more), waited)
	}
	// With no commit, the answer holds no bytes after the wait.
	tail = more[len(more)-headerBytes:]
	start = time.Now()
	if state, _, _, _, empty := streamed(t, replicaClient, 0, grown, tail); state != store.LogData || len(empty) != 0 || time.Since(start) < 2900*time.Millisecond {
		t.Fatalf("the idle request answered state %d with %d bytes after %v", state, len(empty), time.Since(start))
	}
}

// TestASynchronousStreamRequestGetsTheStreamReplyAndThreeFields requires that operation 21 answers with the fields of
// operation 20 and then the replica's state, the count that writes wait for, and the count of replicas.
func TestASynchronousStreamRequestGetsTheStreamReplyAndThreeFields(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("k", "v"))
	replicaClient := login(t, address, nil, replicationName, replicationPassword)
	plain := replicaClient.must(t, statusOK, streamRequest(0, 0, nil))
	synchronous := replicaClient.must(t, statusOK, synchronousStreamRequest(0, 0, nil, bytes.Repeat([]byte{7}, identityBytes), 0))
	plainData := plain.rest
	if !bytes.HasPrefix(synchronous.rest, plainData) || len(synchronous.rest) != len(plainData)+9 {
		t.Fatalf("operation 20 returned %d bytes and operation 21 returned %d, which do not extend it by 9", len(plainData), len(synchronous.rest))
	}
	if !bytes.Equal(synchronous.rest[len(plainData):], make([]byte, 9)) {
		t.Fatalf("a primary without synchronous replicas answered the fields %v", synchronous.rest[len(plainData):])
	}
	client.must(t, statusForbidden, synchronousStreamRequest(0, 0, nil, make([]byte, identityBytes), 0))
	login(t, address, nil, adminName, adminPassword).must(t, statusForbidden, synchronousStreamRequest(0, 0, nil, make([]byte, identityBytes), 0))
}
