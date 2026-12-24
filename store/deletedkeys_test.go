package store

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
)

// withDeletedKeysCap runs a test with the deleted-key table's cap lowered.
func withDeletedKeysCap(t *testing.T, limit int) {
	t.Helper()
	earlier := deletedKeysCap
	t.Cleanup(func() { deletedKeysCap = earlier })
	deletedKeysCap = limit
}

// heldDeletions returns the sequence number of each key in the table and its minimum accepted sequence.
func heldDeletions(deletedKeySet *deletedKeys) (held map[string]uint64, minimum uint64) {
	held = map[string]uint64{}
	for currentNode := range deletedKeySet.keys.within("", "", false) {
		held[currentNode.key] = currentNode.version
	}
	return held, deletedKeySet.minimum
}

// deletionsInLog derives the table from the store's log with a list and a map, as a reader of the format
// would: each delete takes its record's sequence number, the list keeps the newest deletedKeysCap, and each
// dropped delete raises the minimum. It needs the log from segment 0 on, and complete is false without it.
func deletionsInLog(store *Store) (held map[string]uint64, minimum uint64, complete bool, err error) {
	segments, err := logSegments(store.files, store.directory)
	if err != nil || len(segments) == 0 || segments[0] != 0 {
		return nil, 0, false, err
	}
	var list []deletion
	chainedChecksum := uint32(0)
	for _, segment := range segments {
		opened, err := store.files.OpenFile(store.path(segment), os.O_RDONLY, 0)
		if err != nil {
			return nil, 0, false, err
		}
		size, err := opened.Seek(0, io.SeekEnd)
		data := make([]byte, size)
		if err == nil {
			_, err = opened.ReadAt(data, 0)
		}
		opened.Close()
		if err != nil && err != io.EOF {
			return nil, 0, false, err
		}
		if segment == store.segment {
			data = data[:store.size]
		}
		if _, err = readRecords(bytes.NewReader(data), segment, chainedChecksum, int64(len(data)), func(record logRecord) error {
			chainedChecksum = record.chainedChecksum
			firstOfRecord := len(list)
			for _, currentChange := range record.changes {
				if currentChange.isDelete && !slices.Contains(list[firstOfRecord:], deletion{currentChange.key, record.sequence}) {
					list = append(list, deletion{currentChange.key, record.sequence})
				}
			}
			return nil
		}); err != nil {
			return nil, 0, false, err
		}
	}
	for len(list) > deletedKeysCap {
		minimum, list = max(minimum, list[0].sequence), list[1:]
	}
	held = map[string]uint64{}
	for _, deletedEntry := range list {
		held[deletedEntry.key] = deletedEntry.sequence
	}
	return held, minimum, true, nil
}

// checkDeletedKeys returns an error when the store's table differs from the one its log gives.
func checkDeletedKeys(store *Store) error {
	expected, expectedMinimum, complete, err := deletionsInLog(store)
	if err != nil || !complete {
		return err
	}
	if held, minimum := heldDeletions(store.deleted); !maps.Equal(held, expected) || minimum != expectedMinimum {
		return fmt.Errorf("the deleted-key table holds %v with the minimum %d, and the log gives %v with %d", held, minimum, expected, expectedMinimum)
	}
	return nil
}

func deleteKeys(t *testing.T, store *Store, keys ...string) {
	t.Helper()
	if err := store.Update(func(transaction *Transaction) error {
		for _, key := range keys {
			transaction.Delete([]byte(key))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func putKeys(t *testing.T, store *Store, keys ...string) {
	t.Helper()
	if err := store.Update(func(transaction *Transaction) error {
		for _, key := range keys {
			transaction.Put([]byte(key), []byte("v"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDeletedKeysTakeTheCommitsLastSequence(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, store, "a", "b", "c")
	deleteKeys(t, store, "a")
	if err := store.Update(func(transaction *Transaction) error {
		transaction.Delete([]byte("b"))
		transaction.Advance()
		transaction.Delete([]byte("c"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// A re-put leaves the entry, and a second delete moves it.
	putKeys(t, store, "a")
	deleteKeys(t, store, "b")
	held, minimum := heldDeletions(store.deleted)
	if expected := map[string]uint64{"a": 2, "b": 6, "c": 4}; !maps.Equal(held, expected) || minimum != 0 {
		t.Fatalf("the table holds %v with the minimum %d, not %v with 0", held, minimum, expected)
	}
}

func TestDeletedKeysDropTheOldestPastTheCap(t *testing.T) {
	withDeletedKeysCap(t, 3)
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	deleteKeys(t, store, "a")
	deleteKeys(t, store, "b")
	deleteKeys(t, store, "c")
	if held, minimum := heldDeletions(store.deleted); len(held) != 3 || minimum != 0 {
		t.Fatalf("a table at its cap holds %v with the minimum %d", held, minimum)
	}
	deleteKeys(t, store, "d")
	if held, minimum := heldDeletions(store.deleted); !maps.Equal(held, map[string]uint64{"b": 2, "c": 3, "d": 4}) || minimum != 1 {
		t.Fatalf("after a fourth delete the table holds %v with the minimum %d", held, minimum)
	}
	// The oldest entry belongs to a key that a later delete moved, so the key stays and the minimum still rises.
	deleteKeys(t, store, "b")
	deleteKeys(t, store, "e")
	if held, minimum := heldDeletions(store.deleted); !maps.Equal(held, map[string]uint64{"b": 5, "d": 4, "e": 6}) || minimum != 3 {
		t.Fatalf("after two more deletes the table holds %v with the minimum %d", held, minimum)
	}
}

func TestACheckpointKeepsTheTable(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d", Options{CacheBytes: 1 << 20, CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, store, "a", "b")
	deleteKeys(t, store, "a")
	putKeys(t, store, "c")
	deleteKeys(t, store, "b")
	before, _ := heldDeletions(store.deleted)
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if held, minimum := heldDeletions(store.deleted); !maps.Equal(held, before) || minimum != 0 {
		t.Fatalf("the checkpoint left the table at %v with the minimum %d, from %v", held, minimum, before)
	}
	// The open reads the table of the checkpoint and adds the delete that the log holds after it.
	deleteKeys(t, store, "c")
	live, _ := heldDeletions(store.deleted)
	reopened, err := openOn(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		t.Fatal(err)
	}
	if held, minimum := heldDeletions(reopened.deleted); !maps.Equal(held, live) || minimum != 0 || len(live) != 3 {
		t.Fatalf("the store opened with %v and the minimum %d, and the live table held %v", held, minimum, live)
	}
}

func TestReplayRebuildsTheDeletedKeyTable(t *testing.T) {
	withDeletedKeysCap(t, 40)
	random := rand.New(rand.NewPCG(3, 4))
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	for range 300 {
		if err := store.Update(func(transaction *Transaction) error {
			for range 1 + random.IntN(4) {
				key := fmt.Sprintf("key%02d", random.IntN(60))
				if random.IntN(2) == 0 {
					transaction.Put([]byte(key), []byte("v"))
				} else {
					transaction.Delete([]byte(key))
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	live, liveMinimum := heldDeletions(store.deleted)
	if len(live) > 40 || liveMinimum == 0 {
		t.Fatalf("the workload left %d entries and the minimum %d, so it never reached the cap", len(live), liveMinimum)
	}
	reopened, err := openOn(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		t.Fatal(err)
	}
	if held, minimum := heldDeletions(reopened.deleted); !maps.Equal(held, live) || minimum != liveMinimum {
		t.Fatalf("the reopened table holds %v with the minimum %d, and the live one %v with %d", held, minimum, live, liveMinimum)
	}
	if err := checkDeletedKeys(reopened); err != nil {
		t.Fatal(err)
	}
}

// TestReplicaTablesEqualThePrimarys pulls into a replica through records and through a copy of a checkpoint,
// and requires the replica's table to equal the primary's.
func TestReplicaTablesEqualThePrimarys(t *testing.T) {
	withDeletedKeysCap(t, 5)
	primary, err := openOn(newMemoryFileSystem(nil), "p", Options{CacheBytes: 1 << 20, CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	replica, err := openOn(newMemoryFileSystem(nil), "f")
	if err != nil {
		t.Fatal(err)
	}
	copies := checkpointCopies
	for round := range 4 {
		for i := range 4 {
			putKeys(t, primary, fmt.Sprintf("k%d%d", round, i))
			deleteKeys(t, primary, fmt.Sprintf("k%d%d", round, i/2))
		}
		if round == 1 {
			if err := primary.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
		if err := pull(primary, replica, 1<<20); err != nil {
			t.Fatal(err)
		}
		held, minimum := heldDeletions(replica.deleted)
		if expected, expectedMinimum := heldDeletions(primary.deleted); !maps.Equal(held, expected) || minimum != expectedMinimum {
			t.Fatalf("round %d: the replica's table holds %v with the minimum %d, and the primary's %v with %d", round, held, minimum, expected, expectedMinimum)
		}
	}
	if checkpointCopies == copies {
		t.Fatal("no copy of a checkpoint ran")
	}
}

// TestTwoDeletesOfAKeyInOneCommitCountOnce deletes one key twice in a commit under a cap of 2 and requires the
// eviction of the first delete to leave the table equal to the one its log gives, before and after an open.
func TestTwoDeletesOfAKeyInOneCommitCountOnce(t *testing.T) {
	withDeletedKeysCap(t, 2)
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, store, "a", "b", "c")
	if err := store.Update(func(transaction *Transaction) error {
		transaction.Delete([]byte("a"))
		transaction.Delete([]byte("a"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	deleteKeys(t, store, "b")
	if err := checkDeletedKeys(store); err != nil {
		t.Fatal(err)
	}
	if held, minimum := heldDeletions(store.deleted); !maps.Equal(held, map[string]uint64{"a": 2, "b": 3}) || minimum != 0 {
		t.Fatalf("the table holds %v with the minimum %d, not a at 2 and b at 3 with 0", held, minimum)
	}
	requireRange(t, store, "a", "b", 1, false, "the delete of a")
	requireRange(t, store, "a", "b", 2, true, "the sequence of the delete of a")
	reopened, err := openOn(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeletedKeys(reopened); err != nil {
		t.Fatal(err)
	}
	live, liveMinimum := heldDeletions(store.deleted)
	if held, minimum := heldDeletions(reopened.deleted); !maps.Equal(held, live) || minimum != liveMinimum {
		t.Fatalf("the reopened table holds %v with the minimum %d, and the live one %v with %d", held, minimum, live, liveMinimum)
	}
}
