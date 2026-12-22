package main

import (
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"
)

// These are the liveness window and timeout of the primaries in this file's tests, and their stream wait is
// 50 ms, so a follower that keeps asking stays inside the window.
const (
	testLiveness = 800 * time.Millisecond
	testTimeout  = 600 * time.Millisecond
)

func synchronousLimits(l *limits) {
	l.followerLiveness, l.synchronousTimeout, l.streamWait = testLiveness, testTimeout, 50*time.Millisecond
}

// startWaitingPrimary serves a primary with a project named one and a key, and then makes its writes wait for
// required followers. The project's credential is written before the wait begins.
func startWaitingPrimary(t *testing.T, required int) (*server, string, *testClient) {
	t.Helper()
	s, address := startPrimary(t, nil, synchronousLimits)
	c := newProject(t, address, nil, "one")
	c.must(t, statusOK, putRequest("seed", "1"))
	s.waitForFollowers(required)
	return s, address, c
}

// A scriptedFollower is a connection that logs in with the replication credential and reports the sequence numbers that
// the test chooses, which stand for a follower's synced log.
type scriptedFollower struct {
	client   *testClient
	identity []byte
}

func newScriptedFollower(t *testing.T, address string, number byte) *scriptedFollower {
	t.Helper()
	identity := make([]byte, identityBytes)
	identity[0] = number
	return &scriptedFollower{client: login(t, address, nil, replicationName, replicationPassword), identity: identity}
}

// report sends operation 21 at the log's start, so the primary answers at once, and returns the reply's three fields.
func (f *scriptedFollower) report(t *testing.T, sequence uint64) (state byte, required, counted uint32) {
	t.Helper()
	reply := f.client.must(t, statusOK, synchronousStreamRequest(0, 0, nil, f.identity, sequence))
	reply.byte()
	reply.uint32()
	reply.uint64()
	reply.uint64()
	reply.bytes()
	state, required, counted = reply.byte(), reply.uint32(), reply.uint32()
	if !reply.whole || len(reply.rest) != 0 {
		t.Fatal("the reply to operation 21 has another shape than the protocol's")
	}
	return state, required, counted
}

// callAsync sends a request on a connection of its own and returns the channel that receives the reply.
func callAsync(t *testing.T, address string, body []byte) <-chan []byte {
	t.Helper()
	c := login(t, address, nil, "one", "one password")
	replies := make(chan []byte, 1)
	go func() {
		reply, err := c.call(body)
		if err != nil {
			reply = []byte{255}
		}
		replies <- reply
	}()
	return replies
}

func committedSequence(s *server) uint64 {
	sequence, _ := s.committed()
	return sequence
}

func receiveWithin(t *testing.T, replies <-chan []byte, wait time.Duration) ([]byte, bool) {
	t.Helper()
	select {
	case reply := <-replies:
		return reply, true
	case <-time.After(wait):
		return nil, false
	}
}

func TestWritesGetTooFewFollowersWhileNoFollowerIsInSync(t *testing.T) {
	s, address, c := startWaitingPrimary(t, 1)
	before := committedSequence(s)
	c.must(t, statusTooFewFollowers, putRequest("k", "v"))
	login(t, address, nil, adminName, adminPassword).must(t, statusTooFewFollowers, setCredentialRequest("two", "other"))
	if committedSequence(s) != before {
		t.Fatalf("refused writes moved the store from sequence %d to %d", before, committedSequence(s))
	}
	if _, _, found := c.get(t, "k"); found {
		t.Fatal("a refused put left its key")
	}
	// A follower that sends operation 20 is ignored.
	plain := login(t, address, nil, replicationName, replicationPassword)
	plain.must(t, statusOK, streamRequest(0, 0, nil))
	c.must(t, statusTooFewFollowers, putRequest("k", "v"))
	// A follower below the primary's sequence is catching up, and the primary refuses until it reaches that sequence.
	follower := newScriptedFollower(t, address, 1)
	if state, required, counted := follower.report(t, 0); state != 1 || required != 1 || counted != 0 {
		t.Fatalf("a follower at 0 of %d reports state %d, %d required, %d counted", before, state, required, counted)
	}
	c.must(t, statusTooFewFollowers, putRequest("k", "v"))
	if state, required, counted := follower.report(t, before); state != 2 || required != 1 || counted != 1 {
		t.Fatalf("a follower at %d reports state %d, %d required, %d counted", before, state, required, counted)
	}
}

func TestAWriteAnswersOKOnlyAfterTheFollowerReportsItsSequence(t *testing.T) {
	s, address, _ := startWaitingPrimary(t, 1)
	follower := newScriptedFollower(t, address, 1)
	follower.report(t, committedSequence(s))
	replies := callAsync(t, address, putRequest("k", "v"))
	if reply, answered := receiveWithin(t, replies, testTimeout/3); answered {
		t.Fatalf("the put answered %v before the follower reported its sequence", reply)
	}
	committed := committedSequence(s)
	// A report below the write's sequence leaves the write waiting.
	follower.report(t, committed-1)
	if reply, answered := receiveWithin(t, replies, testTimeout/6); answered {
		t.Fatalf("the put answered %v when the follower reported the sequence before it", reply)
	}
	follower.report(t, committed)
	reply, answered := receiveWithin(t, replies, 5*time.Second)
	if !answered || reply[0] != statusOK || binary.BigEndian.Uint64(reply[1:]) != committed {
		t.Fatalf("the put answered %v, %v after the follower reported sequence %d", reply, answered, committed)
	}
}

func TestAWriteTheFollowerLeavesUnconfirmedAnswersUnconfirmedAndStaysCommitted(t *testing.T) {
	s, address, c := startWaitingPrimary(t, 1)
	follower := newScriptedFollower(t, address, 1)
	follower.report(t, committedSequence(s))
	started := time.Now()
	reply := c.must(t, statusUnconfirmed, putRequest("k", "v"))
	if waited := time.Since(started); waited < testTimeout {
		t.Fatalf("the put answered Unconfirmed after %v, and the timeout is %v", waited, testTimeout)
	}
	if got := reply.uint64(); got != committedSequence(s) || !reply.whole || len(reply.rest) != 0 {
		t.Fatalf("the reply names sequence %d, and the store is at %d", got, committedSequence(s))
	}
	if value, _, found := c.get(t, "k"); !found || value != "v" {
		t.Fatalf("the primary reads k as %q, %v after the status Unconfirmed", value, found)
	}
	// The follower stays counted while it is heard, so the next write waits again and the connection stays open.
	follower.report(t, committedSequence(s)-1)
	c.must(t, statusUnconfirmed, putRequest("k", "w"))
	// A follower silent for longer than the liveness window leaves the count.
	time.Sleep(testLiveness + 100*time.Millisecond)
	c.must(t, statusTooFewFollowers, putRequest("k", "x"))
}

func TestARefusedTransactionDoesNotWaitForFollowers(t *testing.T) {
	s, address, c := startWaitingPrimary(t, 1)
	follower := newScriptedFollower(t, address, 1)
	follower.report(t, committedSequence(s))
	started := time.Now()
	c.must(t, statusRefused, transactionRequest([]condition{{key: []byte("seed"), version: 999}}, []effect{{operation: effectPut, key: []byte("k"), value: []byte("v")}}))
	if waited := time.Since(started); waited > testTimeout/2 {
		t.Fatalf("a refused transaction waited %v for followers", waited)
	}
}

func TestWritesWaitForEachRequiredFollowerAndCountOneIdentityOnce(t *testing.T) {
	s, address, c := startWaitingPrimary(t, 2)
	first, second := newScriptedFollower(t, address, 1), newScriptedFollower(t, address, 2)
	first.report(t, committedSequence(s))
	// The same identity on a second connection is one follower.
	sameIdentity := &scriptedFollower{client: login(t, address, nil, replicationName, replicationPassword), identity: first.identity}
	sameIdentity.report(t, committedSequence(s))
	c.must(t, statusTooFewFollowers, putRequest("k", "v"))
	second.report(t, committedSequence(s))
	before := committedSequence(s)
	replies := callAsync(t, address, putRequest("k", "v"))
	for committedSequence(s) == before {
		time.Sleep(5 * time.Millisecond)
	}
	committed := committedSequence(s)
	first.report(t, committed)
	if reply, answered := receiveWithin(t, replies, testTimeout/6); answered {
		t.Fatalf("one of two followers reported the write and the put answered %v", reply)
	}
	second.report(t, committed)
	if reply, answered := receiveWithin(t, replies, 5*time.Second); !answered || reply[0] != statusOK {
		t.Fatalf("both followers reported the write and the put answered %v, %v", reply, answered)
	}
}

func TestAnEndedConnectionRemovesItsFollowerAtOnce(t *testing.T) {
	s, address, c := startWaitingPrimary(t, 1)
	follower := newScriptedFollower(t, address, 1)
	follower.report(t, committedSequence(s))
	follower.client.socket.Close()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if reply, err := c.call(putRequest("k", "v")); err == nil && reply[0] == statusTooFewFollowers {
			return
		}
	}
	t.Fatal("a follower whose connection ended stayed in the count")
}

func TestARealSynchronousFollowerHoldsEveryWriteThatWasAcknowledged(t *testing.T) {
	s, address := startPrimary(t, nil, func(l *limits) { l.synchronousTimeout = 10 * time.Second })
	c := newProject(t, address, nil, "one")
	s.waitForFollowers(1)
	running := startFollowerOf(t, t.TempDir(), address, "", true)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if reply, _ := c.call(putRequest("ready", "1")); len(reply) > 0 && reply[0] == statusOK {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the primary answered %v for ten seconds", reply)
		}
	}
	var wait sync.WaitGroup
	for client := range 8 {
		writer := login(t, address, nil, "one", "one password")
		wait.Add(1)
		go func() {
			defer wait.Done()
			for n := range 30 {
				reply, err := writer.call(putRequest(fmt.Sprint("k", client), fmt.Sprint(n)))
				if err != nil || reply[0] != statusOK {
					t.Errorf("a put answered %v, %v", reply, err)
					return
				}
				// The reply shows that the follower synced the commit before the primary answered.
				if position, _ := running.store.LogPosition(); position.Sequence < binary.BigEndian.Uint64(reply[1:]) {
					t.Errorf("the put at sequence %d answered while the follower is at %d", binary.BigEndian.Uint64(reply[1:]), position.Sequence)
					return
				}
			}
		}()
	}
	wait.Wait()
	state, found, err := readSynchronousState(running.directory)
	if err != nil || !found || state.state != 2 || state.required != 1 || state.counted != 1 {
		t.Fatalf("the follower's state file holds %v, %v, %v", state, found, err)
	}
}

func TestAPrimaryWithoutSynchronousFollowersAnswersZerosToOperation21(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	follower := newScriptedFollower(t, address, 1)
	if state, required, counted := follower.report(t, 7); state != 0 || required != 0 || counted != 0 {
		t.Fatalf("the fields are %d, %d, %d", state, required, counted)
	}
}
