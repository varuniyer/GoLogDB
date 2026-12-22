package main

import (
	"testing"
)

func (client *testClient) sequence(t testing.TB) uint64 {
	t.Helper()
	frameFields := client.must(t, statusOK, []byte{operationSequence})
	number := frameFields.uint64()
	if !frameFields.whole || len(frameFields.rest) != 0 {
		t.Fatal("the sequence reply ends at another place than its number")
	}
	return number
}

func TestSequenceReturnsTheLastCommit(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	other := newProject(t, address, nil, "two")
	// The two credentials' own commits come first, and the store counts every project's commits.
	start := client.sequence(t)
	if start == 0 {
		t.Fatal("a store with two credentials has the sequence 0")
	}
	if written := client.must(t, statusOK, putRequest("a", "x")).uint64(); written != start+1 || client.sequence(t) != written {
		t.Fatalf("after a put at %d the sequence is %d, and it was %d", written, client.sequence(t), start)
	}
	client.must(t, statusOK, transactionRequest(nil, nil))
	deleted := other.must(t, statusOK, deleteRequest("a")).uint64()
	if client.sequence(t) != deleted || other.sequence(t) != deleted {
		t.Fatalf("after a delete at %d the sequences are %d and %d", deleted, client.sequence(t), other.sequence(t))
	}
	for _, body := range [][]byte{{operationSequence}, putRequest("b", "x"), {operationSequence}} {
		if err := client.send(body); err != nil {
			t.Fatal(err)
		}
	}
	first, err := client.receive()
	if err != nil || len(first) != 9 || first[0] != statusOK {
		t.Fatalf("the first reply of the pipelined requests is %q, %v", first, err)
	}
	second, _ := client.receive()
	third, _ := client.receive()
	if before, after, written := fieldsOf(first[1:]).uint64(), fieldsOf(third[1:]).uint64(), fieldsOf(second[1:]).uint64(); before != deleted || after != written || written != deleted+1 {
		t.Fatalf("the pipelined requests answer the sequences %d and %d around a put at %d, and the last commit was %d", before, after, written, deleted)
	}
	admin := login(t, address, nil, adminName, adminPassword)
	admin.must(t, statusForbidden, []byte{operationSequence})
}

func fieldsOf(body []byte) *fields { return &fields{rest: body, whole: true} }

// TestAConditionAtAFollowersSequenceSeesThePrimarysLaterWrites reads a range's sequence from a follower that
// has stopped following, and requires the primary to apply the condition to the writes that the follower lacks.
func TestAConditionAtAFollowersSequenceSeesThePrimarysLaterWrites(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	running := startFollower(t, t.TempDir(), address, "")
	for i := range 3 {
		client.must(t, statusOK, putRequest("a/"+string(rune('0'+i)), "x"))
	}
	last := client.must(t, statusOK, putRequest("b/1", "x")).uint64()
	running.waitFor(t, last)
	running.stop()
	reader := login(t, running.address, nil, "one", "one password")
	reader.must(t, statusFollower, unchanged("a/", "b", last))
	held := reader.sequence(t)
	if held != last {
		t.Fatalf("the stopped follower holds the sequence %d, and the primary's last commit is %d", held, last)
	}
	client.must(t, statusOK, putRequest("b/2", "x"))
	client.must(t, statusOK, unchanged("a/", "b", held))
	client.must(t, statusRefused, unchanged("b", "c", held))
	if lagging := reader.sequence(t); lagging != held {
		t.Fatalf("the stopped follower's sequence moved from %d to %d", held, lagging)
	}
}
