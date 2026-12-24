package store

import (
	"errors"
	"strings"
	"testing"
)

// TestDamagedValue flips one bit of a stored value under a running store. A get of that key, a scan over it,
// and verify must return an error, and other keys must still read.
func TestDamagedValue(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	// The value of b lies in a value file, so its damage reaches no other key.
	for key, value := range map[string]string{"a": "the value of a", "b": "the value of b" + strings.Repeat(".", pageBytes), "c": "the value of c"} {
		put(t, store, key, []byte(value))
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	name, offset := fileHolding(t, memory.volatile(), []byte("the value of b."))
	flipBit(memory, name, offset+4)
	if value, _, _, err := getFrom(store, "b"); err == nil {
		t.Errorf("a get of the damaged value returned %q and no error", value)
	}
	if value, _, _, err := getFrom(store, "a"); err != nil || string(value) != "the value of a" {
		t.Errorf("a get of an undamaged value returned %q, %v", value, err)
	}
	if _, err := contents(store); err == nil {
		t.Error("a scan over the damaged value returned no error")
	}
	if summary, err := verifyFiles(memory.volatile()); err == nil {
		t.Errorf("verify returned %v for the damaged store", summary)
	}
	if err := commitStep(store, step{changes: []change{{key: "d", value: []byte("later")}}}); err != nil {
		t.Errorf("a commit after the damaged read returned %v", err)
	}
}

// TestAFailedReadOfAValueFileReturnsTheDisksError fails the open of a value file under a get. The error must be the
// disk's alone.
func TestAFailedReadOfAValueFileReturnsTheDisksError(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	put(t, store, "a", []byte(strings.Repeat("v", pageBytes)))
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	memory.inject = func(faultCall call) *fault {
		if faultCall.name == "open" && faultCall.isValues {
			return &fault{err: errDiskFault}
		}
		return nil
	}
	if _, _, _, err := getFrom(store, "a"); !errors.Is(err, errDiskFault) || strings.Contains(err.Error(), "damaged") {
		t.Errorf("a get whose value file fails to open returned %v", err)
	}
}

// mostlyDead returns a store whose first value file holds three values, of which only the last is live.
func mostlyDead(t *testing.T) (memory *memoryFileSystem, store *Store, name string) {
	t.Helper()
	memory = newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	write := func(letters ...string) {
		for _, letter := range letters {
			put(t, store, letter, []byte(strings.Repeat(letter, 600)))
		}
		if err := store.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	write("a", "b", "c")
	name, _ = fileHolding(t, memory.volatile(), []byte(strings.Repeat("c", 600)))
	write("a", "b")
	put(t, store, "later", nil)
	return memory, store, name
}

// TestAFailedReadFailsTheCollection fails the reads of a value file that a checkpoint collects. The checkpoint
// must return the disk's error and keep the file, and the next one must collect it.
func TestAFailedReadFailsTheCollection(t *testing.T) {
	memory, store, name := mostlyDead(t)
	memory.inject = func(faultCall call) *fault {
		if faultCall.name == "readat" && faultCall.isValues {
			return &fault{err: errDiskFault}
		}
		return nil
	}
	if err := store.Checkpoint(); !errors.Is(err, errDiskFault) {
		t.Fatalf("the checkpoint returned %v", err)
	}
	memory.inject = nil
	if _, held := memory.volatile()[name]; !held {
		t.Fatal("the failed checkpoint removed the value file")
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if _, held := memory.volatile()[name]; held {
		t.Error("the next checkpoint kept the value file")
	}
	requireGet(t, store, "c", strings.Repeat("c", 600), 3)
}

// TestCollectionKeepsADamagedValue damages the live value of a file that is due for collection. The file must
// stay and a get must still fail, so no checkpoint gives the damaged bytes a valid checksum.
func TestCollectionKeepsADamagedValue(t *testing.T) {
	memory, store, name := mostlyDead(t)
	_, offset := fileHolding(t, memory.volatile(), []byte(strings.Repeat("c", 600)))
	flipBit(memory, name, offset+4)
	for range 2 {
		if err := store.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	if _, held := memory.volatile()[name]; !held {
		t.Error("a checkpoint removed the file with the damaged value")
	}
	if value, _, _, err := getFrom(store, "c"); err == nil {
		t.Errorf("a get of the damaged value returned %d bytes and no error", len(value))
	}
}

// TestAFailedOpenClosesItsFiles opens a log that names a dictionary the store lacks, which fails after the open
// took the tree and the log.
func TestAFailedOpenClosesItsFiles(t *testing.T) {
	stored := storedFrom(compressible(500))
	stored[3] = 7
	memory := newMemoryFileSystem(withLog(logWithStoredValue(stored)))
	if _, err := openOn(memory, "d"); err == nil || memory.handles != 0 {
		t.Errorf("the open returned %v and left %d files open", err, memory.handles)
	}
}
