package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gologdb/store"
)

// startSynchronousFollower runs a follower of a fake primary in a new directory, in the mode that its flag selects.
func startSynchronousFollower(t *testing.T, directory, address string, synchronous bool) *follower {
	t.Helper()
	opened, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := serveStore(t, opened, nil, keepLimits)
	f, err := newFollower(s, opened, address, replicationName, replicationPassword, "")
	if err != nil {
		t.Fatal(err)
	}
	if synchronous {
		f.synchronous, f.directory = true, directory
		if f.identity, err = loadIdentity(directory); err != nil {
			t.Fatal(err)
		}
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.run(ctx) }()
	t.Cleanup(func() { stop(); <-done; opened.Close() })
	return f
}

func waitForRequests(t *testing.T, p *fakePrimary, count int) []request {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if got := p.received(); len(got) >= count {
			return got
		}
	}
	t.Fatalf("the fake primary received %d requests, and the test waits for %d", len(p.received()), count)
	return nil
}

func TestASynchronousFollowerSendsItsIdentityAndRecordsTheReportedState(t *testing.T) {
	reported := []byte{store.InSync, 0, 0, 0, 1, 0, 0, 0, 1}
	var mutex sync.Mutex
	primary := startFakePrimary(t, func(request) []byte {
		mutex.Lock()
		defer mutex.Unlock()
		return streamAnswer(0, reported...)
	})
	directory := t.TempDir()
	f := startSynchronousFollower(t, directory, primary.address, true)
	got := waitForRequests(t, primary, 2)
	if got[0].operation != opStreamSynchronous || !bytes.Equal(got[0].identity, f.identity) || got[0].storedSequence != 0 {
		t.Fatalf("the first request is operation %d with identity %x and sequence %d", got[0].operation, got[0].identity, got[0].storedSequence)
	}
	state, found, err := readSynchronousState(directory)
	if err != nil || !found || state != (synchronousState{state: store.InSync, required: 1, counted: 1}) {
		t.Fatalf("the state file holds %v, %v, %v", state, found, err)
	}
	// A change of the reported state replaces the file.
	mutex.Lock()
	reported = []byte{store.CatchingUp, 0, 0, 0, 1, 0, 0, 0, 0}
	mutex.Unlock()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if state, _, _ := readSynchronousState(directory); state.state == store.CatchingUp {
			if state.counted != 0 || state.required != 1 {
				t.Fatalf("the state file holds %v after the change", state)
			}
			return
		}
	}
	t.Fatal("the state file kept the first state after the primary reported another")
}

func TestAFollowerOutsideTheModeSendsOperation20AndWritesTheFilesNowhere(t *testing.T) {
	primary := startFakePrimary(t, func(request) []byte { return streamAnswer(0) })
	directory := t.TempDir()
	startSynchronousFollower(t, directory, primary.address, false)
	for _, r := range waitForRequests(t, primary, 2) {
		if r.operation != opStream {
			t.Fatalf("the follower sent operation %d", r.operation)
		}
	}
	for _, name := range []string{identityFile, synchronousStateFile} {
		if _, err := os.Stat(filepath.Join(directory, name)); err == nil {
			t.Errorf("the directory holds %s", name)
		}
	}
}

func TestASynchronousFollowerRefusesAReplyThatLacksTheThreeFields(t *testing.T) {
	primary := startFakePrimary(t, func(request) []byte { return streamAnswer(0) })
	directory := t.TempDir()
	startSynchronousFollower(t, directory, primary.address, true)
	waitForRequests(t, primary, 1)
	time.Sleep(200 * time.Millisecond)
	if _, found, _ := readSynchronousState(directory); found {
		t.Fatal("the follower recorded a state from a reply that lacks the fields")
	}
	// The follower reconnects after one second, so it sends a second request only after that.
	if got := primary.received(); len(got) != 1 {
		t.Fatalf("the follower sent %d requests within 200 ms of a refused reply", len(got))
	}
}

func TestASynchronousFollowerRefusesAStateAboveInSync(t *testing.T) {
	primary := startFakePrimary(t, func(request) []byte { return streamAnswer(0, 3, 0, 0, 0, 1, 0, 0, 0, 1) })
	directory := t.TempDir()
	startSynchronousFollower(t, directory, primary.address, true)
	waitForRequests(t, primary, 1)
	time.Sleep(200 * time.Millisecond)
	if _, found, _ := readSynchronousState(directory); found {
		t.Fatal("the follower recorded the state 3")
	}
}
