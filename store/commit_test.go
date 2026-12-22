package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestUpdateCommitsUnderTheNextSequenceNumber(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(write func(*Transaction)) {
		t.Helper()
		if err := store.Update(func(transaction *Transaction) error { write(transaction); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	commit(func(transaction *Transaction) {
		transaction.Put([]byte("a"), []byte("one"))
		transaction.Put([]byte("b"), []byte("two"))
	})
	commit(func(transaction *Transaction) {
		transaction.Delete([]byte("a"))
		transaction.Put([]byte("c"), []byte("three"))
	})
	size := func() int64 {
		fileInformation, err := os.Stat(filepath.Join(directory, "00000000.log"))
		if err != nil {
			t.Fatal(err)
		}
		return fileInformation.Size()
	}
	before := size()
	refused := errors.New("refused")
	if err := store.Update(func(transaction *Transaction) error { transaction.Put([]byte("d"), []byte("four")); return refused }); err != refused {
		t.Errorf("an update whose function fails returned %v", err)
	}
	commit(func(transaction *Transaction) {})
	if after := size(); after != before {
		t.Errorf("a refused commit and an empty commit grew the log from %d to %d bytes", before, after)
	}
	commit(func(transaction *Transaction) { transaction.Put([]byte("b"), []byte("again")) })
	for range 2 {
		requireAbsent(t, store, "a")
		requireGet(t, store, "b", "again", 3)
		requireGet(t, store, "c", "three", 2)
		requireAbsent(t, store, "d")
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		if store, err = Open(directory); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTransactionReadsItsOwnChanges(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error { transaction.Put([]byte("a"), []byte("one")); return nil }); err != nil {
		t.Fatal(err)
	}
	require := func(transaction *Transaction, key, value string, version uint64) {
		t.Helper()
		got, gotVersion, found, err := transaction.Get([]byte(key))
		if err != nil || !found || string(got) != value || gotVersion != version {
			t.Errorf("get(%q) in the transaction = %q, version %d, found %v, error %v", key, got, gotVersion, found, err)
		}
	}
	store.Update(func(transaction *Transaction) error {
		require(transaction, "a", "one", 1)
		transaction.Put([]byte("a"), []byte("changed"))
		require(transaction, "a", "changed", 2)
		transaction.Delete([]byte("a"))
		if _, _, found, err := transaction.Get([]byte("a")); found || err != nil {
			t.Errorf("get of a key that the transaction deleted: found %v, error %v", found, err)
		}
		transaction.Put([]byte("b"), []byte("new"))
		require(transaction, "b", "new", 2)
		return nil
	})
	requireAbsent(t, store, "a")
	requireGet(t, store, "b", "new", 2)
}

func TestClosedStoreRefusesACommit(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error { transaction.Put([]byte("a"), nil); return nil }); err == nil {
		t.Error("a closed store acknowledged a commit")
	}
}

func TestSequenceIsTheVersionOfTheCommitsPuts(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	for expected := uint64(1); expected <= 3; expected++ {
		if err := store.Update(func(transaction *Transaction) error {
			if transaction.Sequence() != expected {
				t.Errorf("commit %d has the sequence number %d", expected, transaction.Sequence())
			}
			transaction.Put([]byte("k"), nil)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		requireGet(t, store, "k", "", expected)
	}
}

func TestAdvanceGivesLaterPutsTheNextVersion(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		transaction.Put([]byte("a"), []byte("first"))
		transaction.Put([]byte("b"), nil)
		transaction.Advance()
		transaction.Put([]byte("a"), []byte("second"))
		if applied, err := transaction.Batch([]Condition{{Key: []byte("a"), Version: 1}}, func() error { return nil }); applied || err != nil {
			t.Errorf("a condition on the first put's version holds after the second put: %v, %v", applied, err)
		}
		if applied, err := transaction.Batch([]Condition{{Key: []byte("a"), Version: 2}, {Key: []byte("b"), Version: 1}}, func() error { return nil }); !applied || err != nil {
			t.Errorf("the conditions on the keys' versions in the commit fail: %v, %v", applied, err)
		}
		transaction.Advance()
		transaction.Advance()
		transaction.Put([]byte("c"), nil)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		requireGet(t, store, "a", "second", 2)
		requireGet(t, store, "b", "", 1)
		requireGet(t, store, "c", "", 4)
		if err := store.Update(func(transaction *Transaction) error {
			if transaction.Sequence() != 5 {
				t.Errorf("the commit after the sequence number 4 starts at %d", transaction.Sequence())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if store, err = openOn(newMemoryFileSystem(memory.volatile()), "d"); err != nil {
			t.Fatal(err)
		}
	}
}
