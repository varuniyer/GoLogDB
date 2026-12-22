package store

import (
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// twoRecords returns a log of two commits, each with its marker, and the offset where the second
// commit's record starts.
func twoRecords() (log []byte, second int) {
	first, _ := encodeRecord(1, []change{{key: "a", value: []byte("one"), version: 1}, {key: "b", value: []byte("two"), version: 1}}, 0)
	chainedChecksum := binary.BigEndian.Uint32(first[8:])
	log = append(first, encodeMarker(chainedChecksum)...)
	record, _ := encodeRecord(2, []change{{key: "a", isDelete: true}, {key: "c", value: []byte("three"), version: 2}}, chainedChecksum)
	return append(append(log, record...), encodeMarker(binary.BigEndian.Uint32(record[8:]))...), len(log)
}

// openLog opens a store on a directory whose one segment holds the given bytes, and returns the
// segment's path.
func openLog(t *testing.T, log []byte) (*Store, string, error) {
	path := filepath.Join(t.TempDir(), "00000000.log")
	if err := os.WriteFile(path, log, 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Dir(path))
	return store, path, err
}

func requireGet(t *testing.T, store *Store, key, value string, version uint64) {
	t.Helper()
	store.View(func(reader Reader) error {
		got, gotVersion, found, err := reader.Get([]byte(key))
		if err != nil || !found || string(got) != value || gotVersion != version {
			t.Errorf("get(%q) = %q, version %d, found %v, error %v", key, got, gotVersion, found, err)
		}
		return nil
	})
}

func requireAbsent(t *testing.T, store *Store, key string) {
	t.Helper()
	store.View(func(reader Reader) error {
		if got, _, found, err := reader.Get([]byte(key)); err != nil || found {
			t.Errorf("get(%q) = %q, found %v, error %v", key, got, found, err)
		}
		return nil
	})
}

func TestOpenStartsAnEmptyLog(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	requireAbsent(t, store, "a")
	if fileInformation, err := os.Stat(filepath.Join(directory, "00000000.log")); err != nil || fileInformation.Size() != 0 {
		t.Errorf("the new log: %v, %v", fileInformation, err)
	}
	if err := store.Close(); err != nil {
		t.Error(err)
	}
}

func TestOpenReplaysTheLog(t *testing.T) {
	log, _ := twoRecords()
	store, path, err := openLog(t, log)
	if err != nil {
		t.Fatal(err)
	}
	requireAbsent(t, store, "a")
	requireGet(t, store, "b", "two", 1)
	requireGet(t, store, "c", "three", 2)
	if after, _ := os.ReadFile(path); len(after) != len(log) {
		t.Errorf("the open changed the log's size from %d to %d", len(log), len(after))
	}
}

// TestOpenTruncatesACommitThatACrashCutShort cuts the second record at every length. The store opens
// with the first commit alone and leaves the log as that commit and its marker.
func TestOpenTruncatesACommitThatACrashCutShort(t *testing.T) {
	log, second := twoRecords()
	for cut := second; cut < len(log)-headerBytes; cut++ {
		store, path, err := openLog(t, log[:cut])
		if err != nil {
			t.Fatalf("a log cut at %d of %d bytes: %v", cut, len(log), err)
		}
		requireGet(t, store, "a", "one", 1)
		requireAbsent(t, store, "c")
		if after, _ := os.ReadFile(path); len(after) != second {
			t.Errorf("a log cut at %d bytes is %d bytes after the open, and the first commit ends at %d", cut, len(after), second)
		}
	}
}

func TestOpenWritesTheMarkerOfAWholeLastRecord(t *testing.T) {
	log, _ := twoRecords()
	store, path, err := openLog(t, log[:len(log)-headerBytes])
	if err != nil {
		t.Fatal(err)
	}
	requireGet(t, store, "c", "three", 2)
	if after, _ := os.ReadFile(path); string(after) != string(log) {
		t.Errorf("the log is %d bytes after the open, and the log with the marker is %d", len(after), len(log))
	}
}

// TestOpenRefusesADamagedRecord flips one bit in each byte of the log in turn. A bit of the last
// marker leaves a log that opens with both commits, and every other bit is damage.
func TestOpenRefusesADamagedRecord(t *testing.T) {
	log, _ := twoRecords()
	for place := range log {
		damaged := append([]byte(nil), log...)
		damaged[place] ^= 4
		store, _, err := openLog(t, damaged)
		if place < len(log)-headerBytes {
			if err == nil {
				t.Errorf("a log with a flipped bit in byte %d of %d opens", place, len(log))
			}
		} else if err != nil {
			t.Errorf("a log with a flipped bit in its last marker: %v", err)
		} else {
			requireGet(t, store, "c", "three", 2)
		}
	}
}

// TestOpenRefusesALogWithoutASegmentNumber names logs that the store did not write.
func TestOpenRefusesALogWithoutASegmentNumber(t *testing.T) {
	for _, name := range []string{"notes.log", "1.log", "0000000a.log", "-0000001.log", "000000001.log", ".log"} {
		if _, err := openOn(newMemoryFileSystem(map[string][]byte{name: nil}), "d"); err == nil {
			t.Errorf("the store opened a directory that holds %s", name)
		}
	}
}

// TestOpenKeepsTheSegmentWithTheHighestNumber leaves two segments, as a power cut after a
// compaction's rename does.
func TestOpenKeepsTheSegmentWithTheHighestNumber(t *testing.T) {
	older, _ := encodeRecord(1, []change{{key: "k", value: []byte("old"), version: 1}}, 2)
	newer, _ := encodeRecord(1, []change{{key: "k", value: []byte("new"), version: 1}}, 10)
	memory := newMemoryFileSystem(map[string][]byte{"00000002.log": older, "00000010.log": newer})
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	requireGet(t, store, "k", "new", 1)
	if files := memory.volatile(); len(files) != 1 || files["00000010.log"] == nil {
		t.Errorf("the directory holds %d files after the open", len(files))
	}
}

// TestOpenRefusesADirectoryThatAnotherStoreHolds opens one directory twice, and from a second
// process, which TestMain turns into an open of the directory.
func TestOpenRefusesADirectoryThatAnotherStoreHolds(t *testing.T) {
	directory := t.TempDir()
	first, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := Open(directory); err == nil {
		second.Close()
		t.Error("a second store opened the directory while the first held it")
	}
	otherProcess := func() error {
		opening := exec.Command(os.Args[0], "-test.run=^$")
		opening.Env = append(os.Environ(), "GOLOGDB_OPEN_DIRECTORY="+directory)
		return opening.Run()
	}
	if otherProcess() == nil {
		t.Error("a second process opened the directory while the first store held it")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := otherProcess(); err != nil {
		t.Errorf("a second process's open after the first store closed returned %v", err)
	}
}
