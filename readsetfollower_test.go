package main

import (
	"testing"
)

// The put makes each call a write, so the primary checks the read set and the follower refuses it.
func commitReadSet(t *testing.T, c *testClient, conditions []condition) byte {
	t.Helper()
	reply, err := c.call(transactionRequest(conditions, []effect{{operation: effectPut, key: []byte("result"), value: []byte("done")}}))
	if err != nil || len(reply) == 0 {
		t.Fatalf("a transaction answered %q, %v", reply, err)
	}
	return reply[0]
}

// TestAReadSetFromAFollowerIsCheckedAtThePrimary reads from a follower that holds the history up to one
// sequence number, changes keys on the primary after that number, and requires the primary to refuse
// exactly the conditions that name a change after the follower's sequence.
func TestAReadSetFromAFollowerIsCheckedAtThePrimary(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	c := newProject(t, address, nil, "one")
	for _, key := range []string{"a", "b", "c", "d"} {
		c.must(t, statusOK, putRequest(key, "first"))
	}
	c.must(t, statusOK, deleteRequest("d"))
	running := startFollower(t, t.TempDir(), address, "")
	last := c.must(t, statusOK, putRequest("e", "first")).uint64()
	running.waitFor(t, last)
	reader := login(t, running.address, nil, "one", "one password")
	_, versionOfA, _ := reader.get(t, "a")
	_, sequence := reader.rangeScan(t, "a", "e", 0, "", everything)
	if followerSequence := reader.sequence(t); followerSequence != sequence || sequence != last {
		t.Fatalf("the follower's sequence is %d, its range scan carries %d, and the primary's last commit is %d", followerSequence, sequence, last)
	}
	// The follower stops following, so it serves its state while the primary moves on.
	running.stop()
	c.must(t, statusOK, putRequest("a", "second"))
	c.must(t, statusOK, deleteRequest("c"))
	c.must(t, statusOK, putRequest("d", "again"))
	for _, test := range []struct {
		name       string
		conditions []condition
		status     byte
	}{
		{"a key whose version changed", []condition{{key: []byte("a"), version: versionOfA}}, statusRefused},
		{"a range holding a changed key", []condition{{key: []byte("a"), end: []byte("b"), onRange: true, since: sequence}}, statusRefused},
		{"a range holding a deleted key", []condition{{key: []byte("c"), end: []byte("d"), onRange: true, since: sequence}}, statusRefused},
		{"a range holding a key that was absent and put again", []condition{{key: []byte("d"), end: []byte("e"), onRange: true, since: sequence}}, statusRefused},
		{"a range without a changed key", []condition{{key: []byte("b"), end: []byte("c"), onRange: true, since: sequence}}, statusOK},
		{"a range above the changes", []condition{{key: []byte("e"), end: []byte("f"), onRange: true, since: sequence}}, statusOK},
	} {
		if status := commitReadSet(t, c, test.conditions); status != test.status {
			t.Errorf("%s: the primary answered %d and the test expects %d", test.name, status, test.status)
		}
	}
	// The follower refuses every write, a transaction with a read set included.
	if status := commitReadSet(t, reader, []condition{{key: []byte("b"), end: []byte("c"), onRange: true, since: sequence}}); status != statusFollower {
		t.Errorf("the follower answered a transaction with %d", status)
	}
}
