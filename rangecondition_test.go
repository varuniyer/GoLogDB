package main

import (
	"fmt"
	"testing"

	"gologdb/store"
)

// unchanged is a transaction that puts the key 0 when every key from start to end is as it was at since.
func unchanged(start, end string, since uint64) []byte {
	return transactionRequest([]condition{{key: []byte(start), end: []byte(end), since: since, onRange: true}},
		[]effect{{operation: effectPut, key: []byte("0"), value: []byte("1")}})
}

func TestARangeConditionOverTheWire(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	c, writer := newProject(t, address, nil, "one"), login(t, address, nil, "one", "one password")
	for _, key := range []string{"a/1", "a/2", "b/1"} {
		c.must(t, statusOK, putRequest(key, "x"))
	}
	_, since := c.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
	c.must(t, statusOK, unchanged("a/", "b", since))
	c.must(t, statusOK, unchanged("a/", "", since))
	// A write outside the range leaves the condition.
	writer.must(t, statusOK, putRequest("b/2", "x"))
	writer.must(t, statusOK, putRequest("a", "x"))
	c.must(t, statusOK, unchanged("a/", "b", since))
	c.must(t, statusRefused, unchanged("a/", "", since))
	for name, change := range map[string][]byte{
		"an insert":      putRequest("a/3", "x"),
		"a put":          putRequest("a/1", "y"),
		"a delete":       deleteRequest("a/2"),
		"a range delete": rangeDeleteRequest("a/", "b", 10),
	} {
		_, since = c.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
		c.must(t, statusOK, unchanged("a/", "b", since))
		writer.must(t, statusOK, putRequest("a/0", name))
		c.must(t, statusRefused, unchanged("a/", "b", since))
		_, since = c.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
		writer.must(t, statusOK, change)
		if name == "a delete" || name == "a range delete" {
			c.must(t, statusRefused, unchanged("a/", "b", since))
		}
		if _, held := c.rangeScan(t, "a/", "b", flagKeysOnly, "", everything); held <= since {
			t.Fatalf("%s left the sequence at %d", name, held)
		}
	}
	// A key that another request of the same pipelined requests puts refuses the condition behind it.
	_, since = c.rangeScan(t, "a/", "b", flagKeysOnly, "", everything)
	if err := c.send(putRequest("a/9", "x")); err != nil {
		t.Fatal(err)
	}
	if err := c.send(unchanged("a/", "b", since)); err != nil {
		t.Fatal(err)
	}
	for _, status := range []byte{statusOK, statusRefused} {
		if f, err := c.receive(); err != nil || f[0] != status {
			t.Fatalf("a put and a condition behind it in one set of pipelined requests answered %v with %v, and %d is expected", f, err, status)
		}
	}
}

func TestADeletedKeyRefusesAConditionAtTheSequenceBefore(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	c := newProject(t, address, nil, "one")
	c.must(t, statusOK, putRequest("k", "x"))
	_, before := c.rangeScan(t, "", "", flagKeysOnly, "", 0)
	deleted := c.must(t, statusOK, deleteRequest("k")).uint64()
	c.must(t, statusRefused, unchanged("", "", before))
	c.must(t, statusOK, unchanged("", "", deleted))
}

func TestRangeConditionLimits(t *testing.T) {
	s, address := startServer(t, nil, keepLimits)
	c := newProject(t, address, nil, "one")
	sequence := c.must(t, statusOK, putRequest("k", "x")).uint64()
	ranges := func(count int, since uint64) []byte {
		conditions := make([]condition, count)
		for i := range conditions {
			conditions[i] = condition{key: []byte("a"), end: []byte("b"), since: since, onRange: true}
		}
		return transactionRequest(conditions, nil)
	}
	c.must(t, statusOK, ranges(maxRangeConditions, sequence))
	c.must(t, statusInvalid, ranges(maxRangeConditions+1, sequence))
	c.must(t, statusInvalid, ranges(1, sequence+1))
	keys := func(count int) []byte {
		conditions := make([]condition, count)
		for i := range conditions {
			conditions[i] = condition{key: fmt.Appendf(nil, "missing%d", i), absent: true}
		}
		return transactionRequest(conditions, nil)
	}
	c.must(t, statusOK, keys(maxKeyConditions))
	c.must(t, statusInvalid, keys(maxKeyConditions+1))
	// A range that holds one key more than the 1,000,000 that docs/limits.md gives as the scan limit.
	if err := s.store.Update(func(transaction *store.Transaction) error {
		for i := range 1_000_001 {
			transaction.Put(fmt.Appendf(nil, "pone\x00big%07d", i), nil)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, sequence = c.rangeScan(t, "", "", flagKeysOnly, "", 0)
	c.must(t, statusInvalid, unchanged("big", "bih", sequence))
	c.must(t, statusOK, unchanged("big0000000", "big0000010", sequence))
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
