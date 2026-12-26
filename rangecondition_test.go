package main

import (
	"fmt"
	"testing"

	"GoLogDB/caps"
	"GoLogDB/store"
)

// unchanged is a transaction that puts the key 0 when every key from start to end is as it was at since.
func unchanged(start, end string, since uint64) []byte {
	return transactionRequest([]condition{{key: []byte(start), end: []byte(end), since: since, onRange: true}},
		[]effect{{operation: effectPut, key: []byte("0"), value: []byte("1")}})
}

func TestARangeConditionOverTheWire(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client, writer := newProject(t, address, nil, "one"), login(t, address, nil, "one", "one password")
	for _, key := range []string{"a/1", "a/2", "b/1"} {
		client.must(t, statusOK, putRequest(key, "x"))
	}
	_, since := client.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
	client.must(t, statusOK, unchanged("a/", "b", since))
	client.must(t, statusOK, unchanged("a/", "", since))
	// A write outside the range leaves the condition.
	writer.must(t, statusOK, putRequest("b/2", "x"))
	writer.must(t, statusOK, putRequest("a", "x"))
	client.must(t, statusOK, unchanged("a/", "b", since))
	client.must(t, statusRefused, unchanged("a/", "", since))
	for name, change := range map[string][]byte{
		"an insert":      putRequest("a/3", "x"),
		"a put":          putRequest("a/1", "y"),
		"a delete":       deleteRequest("a/2"),
		"a range delete": rangeDeleteRequest("a/", "b", 10),
	} {
		_, since = client.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
		client.must(t, statusOK, unchanged("a/", "b", since))
		writer.must(t, statusOK, putRequest("a/0", name))
		client.must(t, statusRefused, unchanged("a/", "b", since))
		_, since = client.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
		writer.must(t, statusOK, change)
		if name == "a delete" || name == "a range delete" {
			client.must(t, statusRefused, unchanged("a/", "b", since))
		}
		if _, held := client.rangeScan(t, "a/", "b", flagKeysOnly, "", everything); held <= since {
			t.Fatalf("%s left the sequence at %d", name, held)
		}
	}
	// A key that another request of the same pipelined requests puts refuses the condition behind it.
	_, since = client.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
	if err := client.send(putRequest("a/9", "x")); err != nil {
		t.Fatal(err)
	}
	if err := client.send(unchanged("a/", "b", since)); err != nil {
		t.Fatal(err)
	}
	for _, status := range []byte{statusOK, statusRefused} {
		if reply, err := client.receive(); err != nil || reply[0] != status {
			t.Fatalf("a put and a condition behind it in one set of pipelined requests answered %v with %v, and %d is expected", reply, err, status)
		}
	}
}

func TestADeletedKeyRefusesAConditionAtTheSequenceBefore(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("k", "x"))
	_, before := client.rangeScan(t, "", "", flagKeysOnly, "", 0)
	deleted := client.must(t, statusOK, deleteRequest("k")).uint64()
	client.must(t, statusRefused, unchanged("", "", before))
	client.must(t, statusOK, unchanged("", "", deleted))
}

func TestRangeConditionLimits(t *testing.T) {
	runningServer, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	sequence := client.must(t, statusOK, putRequest("k", "x")).uint64()
	ranges := func(count int, since uint64) []byte {
		conditions := make([]condition, count)
		for i := range conditions {
			conditions[i] = condition{key: []byte("a"), end: []byte("b"), since: since, onRange: true}
		}
		return transactionRequest(conditions, nil)
	}
	client.must(t, statusOK, ranges(caps.RangeConditions, sequence))
	client.must(t, statusInvalid, ranges(caps.RangeConditions+1, sequence))
	client.must(t, statusInvalid, ranges(1, sequence+1))
	keys := func(count int) []byte {
		conditions := make([]condition, count)
		for i := range conditions {
			conditions[i] = condition{key: fmt.Appendf(nil, "missing%d", i), absent: true}
		}
		return transactionRequest(conditions, nil)
	}
	client.must(t, statusOK, keys(caps.KeyConditions))
	client.must(t, statusInvalid, keys(caps.KeyConditions+1))
	// A range that holds one key more than the 1,000,000 that docs/limits.md gives as the scan limit.
	if err := runningServer.store.Update(func(transaction *store.Transaction) error {
		for i := range 1_000_001 {
			transaction.Put(fmt.Appendf(nil, "pone\x00big%07d", i), nil)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, sequence = client.rangeScan(t, "", "", flagKeysOnly, "", 0)
	client.must(t, statusInvalid, unchanged("big", "bih", sequence))
	client.must(t, statusOK, unchanged("big0000000", "big0000010", sequence))
}

// TestARangeConditionStaysInsideItsPrefix lets projects whose names share a prefix put and delete keys that hold
// 0xff bytes, and requires that each project's writes leave every other project's range condition as it was.
func TestARangeConditionStaysInsideItsPrefix(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	keys := []string{"", "\x00", "k", "\xff", "\xff\xff"}
	names := []string{"a", "ab", "b"}
	projects := map[string]*testClient{}
	for _, name := range names {
		projects[name] = newProject(t, address, nil, name)
		projects[name].must(t, statusOK, putRequest("k", name))
	}
	for _, name := range names {
		_, since := projects[name].rangeScan(t, "", "", flagKeysOnly, "", 0)
		for _, other := range names {
			if other == name {
				continue
			}
			for _, key := range keys {
				projects[other].must(t, statusOK, putRequest(key, other))
				projects[other].must(t, statusOK, deleteRequest(key))
			}
			projects[other].must(t, statusOK, rangeDeleteRequest("", "", 100))
		}
		projects[name].must(t, statusOK, unchanged("", "", since))
		projects[name].must(t, statusOK, unchanged("\xff", "", since))
		projects[name].must(t, statusOK, putRequest("\xff\xff", name))
		projects[name].must(t, statusRefused, unchanged("\xff", "", since))
	}
}
