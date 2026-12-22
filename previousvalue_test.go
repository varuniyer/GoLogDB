package main

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
)

// previous reads the reply of an operation 12 or 13 after its status byte: the sequence number or version, and then the
// entry that the write replaced.
func previous(frameFields *fields) (sequence uint64, found bool, version uint64, value string) {
	sequence, found = frameFields.uint64(), frameFields.byte() == 1
	if found {
		version, value = frameFields.uint64(), string(frameFields.bytes())
	}
	if !frameFields.whole || len(frameFields.rest) != 0 {
		panic("a reply that returns a previous value has another shape than the protocol's")
	}
	return sequence, found, version, value
}

func TestPreviousValuesOverTheWire(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	first, found, _, _ := previous(client.must(t, statusOK, putReturningPreviousRequest("k", "one")))
	if found {
		t.Fatal("the first put finds a previous value")
	}
	if _, version, _ := client.get(t, "k"); version != first {
		t.Fatalf("the put replies with the version %d, and the key holds %d", first, version)
	}
	second, found, version, value := previous(client.must(t, statusOK, putReturningPreviousRequest("k", "two")))
	if !found || version != first || value != "one" || second != first+1 {
		t.Fatalf("the second put returns %d, %v, %d, and %q", second, found, version, value)
	}
	deleted, found, version, value := previous(client.must(t, statusOK, deleteReturningPreviousRequest("k")))
	if !found || version != second || value != "two" || deleted != second+1 {
		t.Fatalf("the delete returns %d, %v, %d, and %q", deleted, found, version, value)
	}
	if _, found, _, _ = previous(client.must(t, statusOK, deleteReturningPreviousRequest("k"))); found {
		t.Fatal("a second delete finds a value")
	}
	client.must(t, statusOK, putRequest("empty", ""))
	if _, found, version, value = previous(client.must(t, statusOK, deleteReturningPreviousRequest("empty"))); !found || value != "" {
		t.Fatalf("the delete of an empty value returns %v and %q", found, value)
	}
}

func TestPipelinedWritesChainTheirPreviousValues(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	bodies := [][]byte{putReturningPreviousRequest("chain", "0"), putReturningPreviousRequest("chain", "1"), deleteReturningPreviousRequest("chain"), putReturningPreviousRequest("chain", "3")}
	for _, body := range bodies {
		client.send(body)
	}
	want := []struct {
		found bool
		value string
	}{{false, ""}, {true, "0"}, {true, "1"}, {false, ""}}
	for i, expected := range want {
		reply, err := client.receive()
		if err != nil || reply[0] != statusOK {
			t.Fatal(reply, err)
		}
		if _, found, _, value := previous(&fields{rest: reply[1:], whole: true}); found != expected.found || value != expected.value {
			t.Fatalf("write %d returns %v and %q, and the test expects %v and %q", i, found, value, expected.found, expected.value)
		}
	}
}

func TestPreviousValuesStayInsideTheProject(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	project, prefixProject := newProject(t, address, nil, "a"), newProject(t, address, nil, "ab")
	project.must(t, statusOK, putRequest("k", "A"))
	prefixProject.must(t, statusOK, putRequest("k", "AB"))
	if _, found, _, value := previous(prefixProject.must(t, statusOK, putReturningPreviousRequest("k", "AB2"))); !found || value != "AB" {
		t.Fatalf("ab sees %v and %q", found, value)
	}
	if _, found, _, value := previous(project.must(t, statusOK, deleteReturningPreviousRequest("k"))); !found || value != "A" {
		t.Fatalf("a sees %v and %q", found, value)
	}
	if value, _, _ := prefixProject.get(t, "k"); value != "AB2" {
		t.Fatalf("ab holds %q", value)
	}
	admin := login(t, address, nil, adminName, adminPassword)
	admin.must(t, statusForbidden, putReturningPreviousRequest("k", "x"))
	admin.must(t, statusForbidden, deleteReturningPreviousRequest("k"))
	replication := login(t, address, nil, replicationName, replicationPassword)
	replication.must(t, statusForbidden, putReturningPreviousRequest("k", "x"))
	replication.must(t, statusForbidden, deleteReturningPreviousRequest("k"))
}

func TestAReturnedValueLimitRefusesTheWriteThatPassesIt(t *testing.T) {
	_, address := startServer(t, nil, func(serverLimits *limits) { serverLimits.returnedBytes = 100 })
	client := newProject(t, address, nil, "one")
	big := strings.Repeat("x", 150)
	client.must(t, statusOK, putRequest("a", big))
	client.must(t, statusOK, putRequest("b", big))
	// A write alone in its commit returns its value whole, even above the limit.
	if _, found, _, value := previous(client.must(t, statusOK, putReturningPreviousRequest("a", strings.Repeat("y", 200)))); !found || value != big {
		t.Fatalf("a write alone returns %v and %q", found, value)
	}
	// Two writes in one commit return 350 bytes against the limit of 100, so the second is refused and changes nothing. One socket write holds the three requests, which puts them in one commit.
	var pipelinedRequests []byte
	for _, body := range [][]byte{deleteReturningPreviousRequest("a"), deleteReturningPreviousRequest("b"), putRequest("c", "after")} {
		pipelinedRequests = append(append(pipelinedRequests, uint32Bytes(uint32(len(body)))...), body...)
	}
	if _, err := client.socket.Write(pipelinedRequests); err != nil {
		t.Fatal(err)
	}
	var statuses []byte
	for range 3 {
		reply, err := client.receive()
		if err != nil {
			t.Fatal(err)
		}
		statuses = append(statuses, reply[0])
	}
	if string(statuses) != string([]byte{statusOK, statusInvalid, statusOK}) {
		t.Fatalf("the statuses are %v", statuses)
	}
	if value, _, found := client.get(t, "b"); !found || value != big {
		t.Fatalf("the refused delete left b as %q, %v", value, found)
	}
	if _, _, found := client.get(t, "a"); found {
		t.Fatal("the delete that the limit admitted left a")
	}
}

func TestAFailedCommitAnswersFailedWithoutAPreviousValue(t *testing.T) {
	var failing atomic.Bool
	_, address := startServer(t, nil, func(serverLimits *limits) { serverLimits.failCommit = failing.Load })
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("k", "committed"))
	failing.Store(true)
	for _, body := range [][]byte{putReturningPreviousRequest("k", "v"), deleteReturningPreviousRequest("k"), putRequest("k", "w"), putReturningPreviousRequest("j", "v")} {
		client.send(body)
	}
	for i := range 4 {
		if reply, err := client.receive(); err != nil || string(reply) != string([]byte{statusFailed}) {
			t.Fatalf("write %d of a failed commit answers %v, %v", i, reply, err)
		}
	}
	failing.Store(false)
	if value, _, found := client.get(t, "k"); !found || value != "committed" {
		t.Fatalf("a failed commit left k as %q, %v", value, found)
	}
	if _, _, found := client.get(t, "j"); found {
		t.Fatal("a failed commit left a key")
	}
	if _, found, _, value := previous(client.must(t, statusOK, putReturningPreviousRequest("k", "again"))); !found || value != "committed" {
		t.Fatalf("a commit after the failure returns %v and %q", found, value)
	}
}

// TestPreviousValuesMatchAMap compares a sequential client with a map for random puts and deletes that return the previous value.
func TestPreviousValuesMatchAMap(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	random := rand.New(rand.NewPCG(1, 2))
	model := map[string]string{}
	versions := map[string]uint64{}
	for step := range 1500 {
		key := fmt.Sprintf("k%d", random.IntN(6))
		held, found := model[key]
		var body []byte
		value := strings.Repeat(string(rune('a'+random.IntN(3))), random.IntN(4))
		if random.IntN(2) == 0 {
			body = putReturningPreviousRequest(key, value)
		} else {
			body = deleteReturningPreviousRequest(key)
		}
		sequence, foundBefore, version, previousValue := previous(client.must(t, statusOK, body))
		if foundBefore != found || previousValue != held || foundBefore && version != versions[key] {
			t.Fatalf("step %d: %q returns %v, %d, and %q, and the model holds %v, %d, and %q", step, body, foundBefore, version, previousValue, found, versions[key], held)
		}
		if body[0] == operationPutReturningPrevious {
			model[key], versions[key] = value, sequence
		} else {
			delete(model, key)
		}
	}
}

// TestADeleteOfAnAbsentKeyIsRecordedLikeADelete checks that both deletes of a key that the project lacks take a sequence number and
// leave a deleted key, which a range condition from before them sees.
func TestADeleteOfAnAbsentKeyIsRecordedLikeADelete(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	for name, body := range map[string][]byte{"delete": deleteRequest("absent"), "delete returning the previous": deleteReturningPreviousRequest("absent")} {
		before := client.must(t, statusOK, []byte{operationSequence}).uint64()
		if after := client.must(t, statusOK, body).uint64(); after != before+1 {
			t.Fatalf("a %s of an absent key replies %d after the sequence %d", name, after, before)
		}
		client.must(t, statusRefused, unchanged("absent", "absent\x00", before))
	}
}
