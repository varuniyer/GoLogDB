package store

import (
	"bufio"
	"bytes"
	"fmt"
	"maps"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// valueFileNames returns the value files among files.
func valueFileNames(files map[string][]byte) (names []string) {
	for name := range files {
		if _, isValues := valueNumber(name); isValues {
			names = append(names, name)
		}
	}
	return names
}

// TestMostlyDeadValueFilesGo writes large values, replaces most of them, and follows the value files
// through the checkpoints, a backup, a copy of the checkpoint, and an open that finds a value file that the root leaves unnamed.
func TestMostlyDeadValueFilesGo(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { store.Close() }()
	model := map[string]string{}
	write := func(round string, keys ...int) {
		t.Helper()
		if err := store.Update(func(transaction *Transaction) error {
			for _, i := range keys {
				key, value := fmt.Sprintf("key%d", i), strings.Repeat(round, 700+i)
				transaction.Put([]byte(key), []byte(value))
				model[key] = value
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	compareContents := func(store *Store, when string) {
		t.Helper()
		if found, err := contents(store); err != nil || !maps.Equal(found, model) {
			t.Fatalf("%s: the store holds %s (%v)", when, short(found), err)
		}
	}
	write("a", 0, 1, 2, 3, 4)
	first := valueFileNames(memory.volatile())
	if len(first) != 1 || bytes.Contains(memory.volatile()[treeName], []byte(strings.Repeat("a", 100))) {
		t.Fatalf("the values lie in the files %v and the tree", first)
	}
	write("b", 0, 1, 2)
	if names := valueFileNames(memory.volatile()); len(names) != 2 {
		t.Fatalf("a file with dead records left the files %v", names)
	}
	// A View that started before the files are removed still reads them.
	if err := store.View(func(reader Reader) error {
		write("c", 5)
		if value, _, _, err := reader.Get([]byte("key3")); err != nil || string(value) != model["key3"] {
			t.Fatalf("the View read %d bytes and %v", len(value), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	write("d", 6)
	if _, held := memory.volatile()[first[0]]; held {
		t.Fatalf("the file with 3 of 5 values dead stayed among %v", valueFileNames(memory.volatile()))
	}
	compareContents(store, "after the collection")
	if _, err := verifyFiles(memory.volatile()); err != nil {
		t.Fatal(err)
	}

	backups := newMemoryFileSystem(nil)
	summary, err := backupOn(memory, backups, "d", "to")
	if err != nil || summary.Keys != len(model) {
		t.Fatalf("the backup is %v (%v), and the store holds %d keys", summary, err, len(model))
	}
	restored, err := openOn(backups, "to")
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	compareContents(restored, "the backup")

	replicaFiles := newMemoryFileSystem(nil)
	replica, err := openOn(replicaFiles, "r")
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	retention := store.Retain()
	checkpointCopy, err := replica.BeginCheckpointCopy()
	if err != nil {
		t.Fatal(err)
	}
	for size := int64(1); checkpointCopy.Size() < size; {
		read, err := retention.ReadCheckpoint(checkpointCopy.Size(), 997)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkpointCopy.Append(read.Data); err != nil {
			t.Fatal(err)
		}
		size = read.Size
	}
	retention.Release()
	if err := checkpointCopy.Finish(); err != nil {
		t.Fatal(err)
	}
	compareContents(replica, "the copy")
	if _, err := verifyFiles(replicaFiles.volatile()); err != nil {
		t.Fatal(err)
	}

	store.Close()
	const unnamed = "00000000000000ff.val"
	files := memory.volatile()
	files[unnamed] = []byte("left by a checkpoint that a crash cut short")
	memory = newMemoryFileSystem(files)
	if store, err = openOn(memory, "d"); err != nil {
		t.Fatal(err)
	}
	if _, held := memory.volatile()[unnamed]; held {
		t.Error("an open left the unnamed value file")
	}
	compareContents(store, "after a reopen")
}

// TestReadsRunBesideCheckpoints scans and counts while a writer replaces large values and starts
// checkpoints. Each commit keeps the number of keys and gives every key one round's value.
func TestReadsRunBesideCheckpoints(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d", Options{CacheBytes: 1 << 12, CheckpointBytes: 1 << 12})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const keys = 60
	write := func(round int) {
		if err := store.Update(func(transaction *Transaction) error {
			for i := range keys {
				transaction.Delete(fmt.Appendf(nil, "key/%d/%d", round-1, i))
				transaction.Put(fmt.Appendf(nil, "key/%d/%d", round, i), bytes.Repeat([]byte{byte(round)}, 20+i*10))
			}
			return nil
		}); err != nil {
			t.Error(err)
		}
		if err := store.CheckpointIfDue(); err != nil {
			t.Error(err)
		}
	}
	write(0)
	var reading sync.WaitGroup
	var writingDone atomic.Bool
	for range 3 {
		reading.Go(func() {
			for !writingDone.Load() {
				if err := store.View(func(reader Reader) error {
					entries, _, err := reader.Scan(Range{}, false, 1000)
					if count := reader.Count([]byte("key/")); count != keys || len(entries) != keys {
						t.Errorf("a read saw %d keys and a count of %d", len(entries), count)
					}
					for _, entry := range entries {
						if err == nil && entry.Value[0] != entries[0].Value[0] {
							t.Errorf("a read saw values of two rounds")
						}
					}
					return err
				}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for round := range 100 {
		write(round + 1)
	}
	writingDone.Store(true)
	reading.Wait()
}

// TestSmallValueFilesMerge writes one small value file per checkpoint and expects the files to merge once they are due.
func TestSmallValueFilesMerge(t *testing.T) {
	previousTarget, previousMost := valueFileTarget, mostSmallValueFiles
	defer func() { valueFileTarget, mostSmallValueFiles = previousTarget, previousMost }()
	for name, bounds := range map[string]struct {
		target uint64
		most   int
	}{"by their bytes": {4000, 100}, "by their number": {1 << 30, 3}} {
		valueFileTarget, mostSmallValueFiles = bounds.target, bounds.most
		memory := newMemoryFileSystem(nil)
		store, err := openOn(memory, "d")
		if err != nil {
			t.Fatal(err)
		}
		model := map[string]string{}
		for i := range 40 {
			key, value := fmt.Sprintf("key%02d", i), strings.Repeat("v", 700+i)
			if err := store.Update(func(transaction *Transaction) error {
				transaction.Put([]byte(key), []byte(value))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := store.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			model[key] = value
		}
		// The merges keep the files of 40 checkpoints to 12 at most.
		if names := valueFileNames(memory.volatile()); len(names) > 12 {
			t.Errorf("%s: 40 small files became %d files", name, len(names))
		}
		if found, err := contents(store); err != nil || !maps.Equal(found, model) {
			t.Errorf("%s: the store holds %s (%v)", name, short(found), err)
		}
		if _, err := verifyFiles(memory.volatile()); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		store.Close()
	}
}

// A value file's number is random, so it can be 0.
func TestValueFileZeroIsRead(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	opened, err := memory.OpenFile(valuePath("d", 0), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	pages := newPager(memory, "d", nil, 0)
	writer := valueWriter{pages: pages, file: opened, buffered: bufio.NewWriter(opened)}
	value := []byte(strings.Repeat("v", 700))
	place := writer.add("key", value)
	if err := writer.buffered.Flush(); err != nil {
		t.Fatal(err)
	}
	read, err := snapshot{pages: pages}.appendValue(nil, "key", item{length: uint32(len(value)), place: place})
	if err != nil || place.number != 0 || !bytes.Equal(read, value) {
		t.Fatalf("the value in file %016x reads as %d bytes (%v)", place.number, len(read), err)
	}
}
