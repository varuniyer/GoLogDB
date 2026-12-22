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

func synchronousLimits(serverLimits *limits) {
	serverLimits.followerLiveness, serverLimits.synchronousTimeout, serverLimits.streamWait = testLiveness, testTimeout, 50*time.Millisecond
}

// startWaitingPrimary serves a primary with a project named one and a key, and then makes its writes wait for
// required followers. The project's credential is written before the wait begins.
func startWaitingPrimary(t *testing.T, required int) (*server, string, *testClient) {
	t.Helper()
	runningServer, address := startPrimary(t, nil, synchronousLimits)
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("seed", "1"))
	runningServer.waitForFollowers(required)
	return runningServer, address, client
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
func (scripted *scriptedFollower) report(t *testing.T, sequence uint64) (state byte, required, counted uint32) {
	t.Helper()
	reply := scripted.client.must(t, statusOK, synchronousStreamRequest(0, 0, nil, scripted.identity, sequence))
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
	client := login(t, address, nil, "one", "one password")
	replies := make(chan []byte, 1)
	go func() {
		reply, err := client.call(body)
		if err != nil {
			reply = []byte{255}
		}
		replies <- reply
	}()
	return replies
}

func committedSequence(runningServer *server) uint64 {
	sequence, _ := runningServer.committed()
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

func TestWritesGetTooFewFollowersWhileNoFollowerIsUpToDate(t *testing.T) {
	runningServer, address, client := startWaitingPrimary(t, 1)
	before := committedSequence(runningServer)
	client.must(t, statusTooFewFollowers, putRequest("k", "v"))
	login(t, address, nil, adminName, adminPassword).must(t, statusTooFewFollowers, setCredentialRequest("two", "other"))
	if committedSequence(runningServer) != before {
		t.Fatalf("refused writes moved the store from sequence %d to %d", before, committedSequence(runningServer))
	}
	if _, _, found := client.get(t, "k"); found {
		t.Fatal("a refused put left its key")
	}
	// A follower that sends operation 20 is ignored.
	plain := login(t, address, nil, replicationName, replicationPassword)
	plain.must(t, statusOK, streamRequest(0, 0, nil))
	client.must(t, statusTooFewFollowers, putRequest("k", "v"))
	// A follower below the primary's sequence is behind, and the primary refuses until it reaches that sequence.
	scripted := newScriptedFollower(t, address, 1)
	if state, required, counted := scripted.report(t, 0); state != 1 || required != 1 || counted != 0 {
		t.Fatalf("a follower at 0 of %d reports state %d, %d required, %d counted", before, state, required, counted)
	}
	client.must(t, statusTooFewFollowers, putRequest("k", "v"))
	if state, required, counted := scripted.report(t, before); state != 2 || required != 1 || counted != 1 {
		t.Fatalf("a follower at %d reports state %d, %d required, %d counted", before, state, required, counted)
	}
}

func TestAWriteAnswersOKOnlyAfterTheFollowerReportsItsSequence(t *testing.T) {
	runningServer, address, _ := startWaitingPrimary(t, 1)
	scripted := newScriptedFollower(t, address, 1)
	scripted.report(t, committedSequence(runningServer))
	replies := callAsync(t, address, putRequest("k", "v"))
	if reply, answered := receiveWithin(t, replies, testTimeout/3); answered {
		t.Fatalf("the put answered %v before the follower reported its sequence", reply)
	}
	committed := committedSequence(runningServer)
	// A report below the write's sequence leaves the write waiting.
	scripted.report(t, committed-1)
	if reply, answered := receiveWithin(t, replies, testTimeout/6); answered {
		t.Fatalf("the put answered %v when the follower reported the sequence before it", reply)
	}
	scripted.report(t, committed)
	reply, answered := receiveWithin(t, replies, 5*time.Second)
	if !answered || reply[0] != statusOK || binary.BigEndian.Uint64(reply[1:]) != committed {
		t.Fatalf("the put answered %v, %v after the follower reported sequence %d", reply, answered, committed)
	}
}

func TestAWriteTheFollowerLeavesUnconfirmedAnswersUnconfirmedAndStaysCommitted(t *testing.T) {
	runningServer, address, client := startWaitingPrimary(t, 1)
	scripted := newScriptedFollower(t, address, 1)
	scripted.report(t, committedSequence(runningServer))
	started := time.Now()
	reply := client.must(t, statusUnconfirmed, putRequest("k", "v"))
	if waited := time.Since(started); waited < testTimeout {
		t.Fatalf("the put answered Unconfirmed after %v, and the timeout is %v", waited, testTimeout)
	}
	if got := reply.uint64(); got != committedSequence(runningServer) || !reply.whole || len(reply.rest) != 0 {
		t.Fatalf("the reply names sequence %d, and the store is at %d", got, committedSequence(runningServer))
	}
	if value, _, found := client.get(t, "k"); !found || value != "v" {
		t.Fatalf("the primary reads k as %q, %v after the status Unconfirmed", value, found)
	}
	// The follower stays counted while it is alive, so the next write waits again and the connection stays open.
	scripted.report(t, committedSequence(runningServer)-1)
	client.must(t, statusUnconfirmed, putRequest("k", "w"))
	// A follower silent for longer than the liveness window leaves the count.
	time.Sleep(testLiveness + 100*time.Millisecond)
	client.must(t, statusTooFewFollowers, putRequest("k", "x"))
}

func TestARefusedTransactionDoesNotWaitForFollowers(t *testing.T) {
	runningServer, address, client := startWaitingPrimary(t, 1)
	scripted := newScriptedFollower(t, address, 1)
	scripted.report(t, committedSequence(runningServer))
	started := time.Now()
	client.must(t, statusRefused, transactionRequest([]condition{{key: []byte("seed"), version: 999}}, []effect{{operation: effectPut, key: []byte("k"), value: []byte("v")}}))
	if waited := time.Since(started); waited > testTimeout/2 {
		t.Fatalf("a refused transaction waited %v for followers", waited)
	}
}

func TestWritesWaitForEachRequiredFollowerAndCountOneIdentityOnce(t *testing.T) {
	runningServer, address, client := startWaitingPrimary(t, 2)
	first, second := newScriptedFollower(t, address, 1), newScriptedFollower(t, address, 2)
	first.report(t, committedSequence(runningServer))
	// The same identity on a second connection is one follower.
	sameIdentity := &scriptedFollower{client: login(t, address, nil, replicationName, replicationPassword), identity: first.identity}
	sameIdentity.report(t, committedSequence(runningServer))
	client.must(t, statusTooFewFollowers, putRequest("k", "v"))
	second.report(t, committedSequence(runningServer))
	before := committedSequence(runningServer)
	replies := callAsync(t, address, putRequest("k", "v"))
	for committedSequence(runningServer) == before {
		time.Sleep(5 * time.Millisecond)
	}
	committed := committedSequence(runningServer)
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
	runningServer, address, client := startWaitingPrimary(t, 1)
	scripted := newScriptedFollower(t, address, 1)
	scripted.report(t, committedSequence(runningServer))
	scripted.client.socket.Close()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if reply, err := client.call(putRequest("k", "v")); err == nil && reply[0] == statusTooFewFollowers {
			return
		}
	}
	t.Fatal("a follower whose connection ended stayed in the count")
}

func TestARealSynchronousFollowerHoldsEveryWriteThatWasAcknowledged(t *testing.T) {
	runningServer, address := startPrimary(t, nil, func(serverLimits *limits) { serverLimits.synchronousTimeout = 10 * time.Second })
	client := newProject(t, address, nil, "one")
	runningServer.waitForFollowers(1)
	running := startFollowerOf(t, t.TempDir(), address, "", true)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if reply, _ := client.call(putRequest("ready", "1")); len(reply) > 0 && reply[0] == statusOK {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the primary answered %v for ten seconds", reply)
		}
	}
	var wait sync.WaitGroup
	for clientNumber := range 8 {
		writer := login(t, address, nil, "one", "one password")
		wait.Add(1)
		go func() {
			defer wait.Done()
			for n := range 30 {
				reply, err := writer.call(putRequest(fmt.Sprint("k", clientNumber), fmt.Sprint(n)))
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
	scripted := newScriptedFollower(t, address, 1)
	if state, required, counted := scripted.report(t, 7); state != 0 || required != 0 || counted != 0 {
		t.Fatalf("the fields are %d, %d, %d", state, required, counted)
	}
}
