package store

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"testing"
)

func TestCompactKeepsTheLiveRecordsAndTheirVersions(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	put := func(key string, value []byte) {
		t.Helper()
		if err := store.Update(func(transaction *Transaction) error { transaction.Put([]byte(key), value); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	large := bytes.Repeat([]byte("v"), 3*groupBytes/2)
	put("a", []byte("one"))
	put("large", large)
	put("a", []byte("two"))
	put("b", []byte("three"))
	put("large", large)
	if err := store.Update(func(transaction *Transaction) error { transaction.Delete([]byte("b")); return nil }); err != nil {
		t.Fatal(err)
	}
	names := func() []string {
		names, err := disk{}.ReadDirectory(directory)
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	before, _ := os.Stat(store.path(0))
	if err := store.Compact(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(store.path(1))
	if err != nil || !slices.Equal(names(), []string{"00000001.index-log", "00000001.log"}) || after.Size() >= before.Size()-int64(len(large)) {
		t.Fatalf("the compaction left %v, from %d to %v bytes, error %v", names(), before.Size(), after, err)
	}
	for range 2 {
		requireGet(t, store, "a", "two", 3)
		requireAbsent(t, store, "b")
		requireGet(t, store, "large", string(large), 5)
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		if store, err = Open(directory); err != nil {
			t.Fatal(err)
		}
	}
	put("c", []byte("after"))
	requireGet(t, store, "c", "after", 7)
}

// TestCompactKeepsTheSequenceNumberOfAnEmptyStore requires that a key which is deleted and put again
// gets a version it never had, when a compaction and a new process come between the two.
func TestCompactKeepsTheSequenceNumberOfAnEmptyStore(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	put := func(transaction *Transaction) error { transaction.Put([]byte("a"), []byte("value")); return nil }
	if err := store.Update(put); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error { transaction.Delete([]byte("a")); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := store.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if store, err = Open(directory); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(put); err != nil {
		t.Fatal(err)
	}
	requireGet(t, store, "a", "value", 3)
}

func TestCompactIfDueCompactsOnceTheLogOutgrowsItsLiveRecords(t *testing.T) {
	defer func(slack int64) { compactionMinimumExtraBytes = slack }(compactionMinimumExtraBytes)
	compactionMinimumExtraBytes = 1000
	directory := t.TempDir()
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		if err := store.Update(func(transaction *Transaction) error {
			transaction.Put([]byte("a"), bytes.Repeat([]byte{byte(i)}, 100))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.CompactIfDue(); err != nil {
			t.Fatal(err)
		}
		if names, err := (disk{}).ReadDirectory(directory); i < 5 && (err != nil || len(names) != 1 || names[0] != "00000000.log") {
			t.Errorf("after %d overwrites the directory holds %v, error %v", i+1, names, err)
		}
	}
	names, err := disk{}.ReadDirectory(directory)
	if err != nil || len(names) != 2 || slices.Contains(names, "00000000.log") {
		t.Errorf("after 40 overwrites the directory holds %v, error %v", names, err)
	}
	requireGet(t, store, "a", string(bytes.Repeat([]byte{39}, 100)), 40)
}

// TestCompactIfDueReturnsTheErrorOfAFailedCompaction fails the open of the new segment.
func TestCompactIfDueReturnsTheErrorOfAFailedCompaction(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 40 {
		if err := store.Update(func(transaction *Transaction) error {
			transaction.Put([]byte("a"), bytes.Repeat([]byte{byte(i)}, 100))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	memory.inject = func(faultCall call) *fault {
		if faultCall.name == "open" {
			return &fault{err: errNoSpace}
		}
		return nil
	}
	if err := store.CompactIfDue(); !errors.Is(err, errNoSpace) {
		t.Errorf("the due compaction returned %v", err)
	}
	memory.inject = nil
	requireGet(t, store, "a", string(bytes.Repeat([]byte{39}, 100)), 40)
	if err := store.CompactIfDue(); err != nil {
		t.Errorf("the second compaction returned %v", err)
	}
	requireGet(t, store, "a", string(bytes.Repeat([]byte{39}, 100)), 40)
}
