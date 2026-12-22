package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestUpdateCommitsUnderTheNextSequenceNumber(t *testing.T) {
	directory := t.TempDir()
	s, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(write func(*Transaction)) {
		t.Helper()
		if err := s.Update(func(tx *Transaction) error { write(tx); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	commit(func(tx *Transaction) { tx.Put([]byte("a"), []byte("one")); tx.Put([]byte("b"), []byte("two")) })
	commit(func(tx *Transaction) { tx.Delete([]byte("a")); tx.Put([]byte("c"), []byte("three")) })
	size := func() int64 {
		info, err := os.Stat(filepath.Join(directory, "00000000.log"))
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	before := size()
	refused := errors.New("refused")
	if err := s.Update(func(tx *Transaction) error { tx.Put([]byte("d"), []byte("four")); return refused }); err != refused {
		t.Errorf("an update whose function fails returned %v", err)
	}
	commit(func(tx *Transaction) {})
	if after := size(); after != before {
		t.Errorf("a refused commit and an empty commit grew the log from %d to %d bytes", before, after)
	}
	commit(func(tx *Transaction) { tx.Put([]byte("b"), []byte("again")) })
	for range 2 {
		requireAbsent(t, s, "a")
		requireGet(t, s, "b", "again", 3)
		requireGet(t, s, "c", "three", 2)
		requireAbsent(t, s, "d")
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s, err = Open(directory); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTransactionReadsItsOwnChanges(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(tx *Transaction) error { tx.Put([]byte("a"), []byte("one")); return nil }); err != nil {
		t.Fatal(err)
	}
	require := func(tx *Transaction, key, value string, version uint64) {
		t.Helper()
		got, gotVersion, found, err := tx.Get([]byte(key))
		if err != nil || !found || string(got) != value || gotVersion != version {
			t.Errorf("get(%q) in the transaction = %q, version %d, found %v, error %v", key, got, gotVersion, found, err)
		}
	}
	s.Update(func(tx *Transaction) error {
		require(tx, "a", "one", 1)
		tx.Put([]byte("a"), []byte("changed"))
		require(tx, "a", "changed", 2)
		tx.Delete([]byte("a"))
		if _, _, found, err := tx.Get([]byte("a")); found || err != nil {
			t.Errorf("get of a key that the transaction deleted: found %v, error %v", found, err)
		}
		tx.Put([]byte("b"), []byte("new"))
		require(tx, "b", "new", 2)
		return nil
	})
	requireAbsent(t, s, "a")
	requireGet(t, s, "b", "new", 2)
}

func TestClosedStoreRefusesACommit(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(tx *Transaction) error { tx.Put([]byte("a"), nil); return nil }); err == nil {
		t.Error("a closed store acknowledged a commit")
	}
}

func TestSequenceIsTheVersionOfTheCommitsPuts(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	for expected := uint64(1); expected <= 3; expected++ {
		if err := s.Update(func(tx *Transaction) error {
			if tx.Sequence() != expected {
				t.Errorf("commit %d has the sequence number %d", expected, tx.Sequence())
			}
			tx.Put([]byte("k"), nil)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		requireGet(t, s, "k", "", expected)
	}
}

func TestAdvanceGivesLaterPutsTheNextVersion(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	s, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(tx *Transaction) error {
		tx.Put([]byte("a"), []byte("first"))
		tx.Put([]byte("b"), nil)
		tx.Advance()
		tx.Put([]byte("a"), []byte("second"))
		if applied, err := tx.Batch([]Condition{{Key: []byte("a"), Version: 1}}, func() error { return nil }); applied || err != nil {
			t.Errorf("a condition on the first put's version holds after the second put: %v, %v", applied, err)
		}
		if applied, err := tx.Batch([]Condition{{Key: []byte("a"), Version: 2}, {Key: []byte("b"), Version: 1}}, func() error { return nil }); !applied || err != nil {
			t.Errorf("the conditions on the keys' versions in the commit fail: %v, %v", applied, err)
		}
		tx.Advance()
		tx.Advance()
		tx.Put([]byte("c"), nil)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		requireGet(t, s, "a", "second", 2)
		requireGet(t, s, "b", "", 1)
		requireGet(t, s, "c", "", 4)
		if err := s.Update(func(tx *Transaction) error {
			if tx.Sequence() != 5 {
				t.Errorf("the commit after the sequence number 4 starts at %d", tx.Sequence())
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if s, err = openOn(newMemoryFileSystem(memory.volatile()), "d"); err != nil {
			t.Fatal(err)
		}
	}
}
