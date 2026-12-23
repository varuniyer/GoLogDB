package main

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gologdb/store"
)

func waitForRequests(t *testing.T, primary *scriptedPrimary, count int) []request {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if got := primary.received(); len(got) >= count {
			return got
		}
	}
	t.Fatalf("the scripted primary received %d requests, and the test waits for %d", len(primary.received()), count)
	return nil
}

func TestASynchronousFollowerSendsItsIdentityAndRecordsTheReportedState(t *testing.T) {
	reported := []byte{store.UpToDate, 0, 0, 0, 1, 0, 0, 0, 1}
	var mutex sync.Mutex
	primary := startScriptedPrimary(t, func(request) []byte {
		mutex.Lock()
		defer mutex.Unlock()
		return streamAnswer(0, reported...)
	})
	directory := t.TempDir()
	followerUnderTest := startFollowerOf(t, directory, primary.address, "", true).follower
	got := waitForRequests(t, primary, 2)
	if got[0].operation != operationStreamSynchronous || !bytes.Equal(got[0].identity, followerUnderTest.identity) || got[0].storedSequence != 0 {
		t.Fatalf("the first request is operation %d with identity %x and sequence %d", got[0].operation, got[0].identity, got[0].storedSequence)
	}
	state, found, err := readSynchronousState(directory)
	if err != nil || !found || state != (synchronousState{state: store.UpToDate, required: 1, counted: 1}) {
		t.Fatalf("the state file holds %v, %v, %v", state, found, err)
	}
	// A change of the reported state replaces the file.
	mutex.Lock()
	reported = []byte{store.Behind, 0, 0, 0, 1, 0, 0, 0, 0}
	mutex.Unlock()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if state, _, _ := readSynchronousState(directory); state.state == store.Behind {
			if state.counted != 0 || state.required != 1 {
				t.Fatalf("the state file holds %v after the change", state)
			}
			return
		}
	}
	t.Fatal("the state file kept the first state after the primary reported another")
}

func TestAFollowerOutsideTheModeSendsOperation20AndWritesTheFilesNowhere(t *testing.T) {
	primary := startScriptedPrimary(t, func(request) []byte { return streamAnswer(0) })
	directory := t.TempDir()
	startFollowerOf(t, directory, primary.address, "", false)
	for _, decodedRequest := range waitForRequests(t, primary, 2) {
		if decodedRequest.operation != operationStream {
			t.Fatalf("the follower sent operation %d", decodedRequest.operation)
		}
	}
	for _, name := range []string{identityFile, synchronousStateFile} {
		if _, err := os.Stat(filepath.Join(directory, name)); err == nil {
			t.Errorf("the directory holds %s", name)
		}
	}
}

func TestASynchronousFollowerRefusesAReplyThatLacksTheThreeFields(t *testing.T) {
	primary := startScriptedPrimary(t, func(request) []byte { return streamAnswer(0) })
	directory := t.TempDir()
	startFollowerOf(t, directory, primary.address, "", true)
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

func TestASynchronousFollowerRefusesAStateAboveUpToDate(t *testing.T) {
	primary := startScriptedPrimary(t, func(request) []byte { return streamAnswer(0, 3, 0, 0, 0, 1, 0, 0, 0, 1) })
	directory := t.TempDir()
	startFollowerOf(t, directory, primary.address, "", true)
	waitForRequests(t, primary, 1)
	time.Sleep(200 * time.Millisecond)
	if _, found, _ := readSynchronousState(directory); found {
		t.Fatal("the follower recorded the state 3")
	}
}
