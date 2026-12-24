package store

import (
	"bytes"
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
	if err != nil || !slices.Equal(names(), []string{"00000001.log"}) || after.Size() >= before.Size()-int64(len(large)) {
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
