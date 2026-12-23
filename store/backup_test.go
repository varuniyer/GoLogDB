package store

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"testing"
)

// backedUp runs a backup on a memory disk that holds a segment, into an empty memory disk, and
// returns the destination's files.
func backedUp(segment uint32, log []byte) (SegmentSummary, map[string][]byte, error) {
	destination := newMemoryFileSystem(nil)
	summary, err := backupOn(newMemoryFileSystem(map[string][]byte{fmt.Sprintf("%08d.log", segment): log}), destination, "d", "b")
	return summary, destination.volatile(), err
}

// TestBackupOfAWholeLog requires that a log that verifies is copied byte for byte under its name, and that
// the copy opens as a store that holds the source's contents.
func TestBackupOfAWholeLog(t *testing.T) {
	compactedSegment, compacted := compactedLog(t)
	for name, test := range map[string]struct {
		segment uint32
		log     []byte
	}{
		"no bytes":               {0, nil},
		"a workload":             {0, validLog()},
		"a compaction's segment": {compactedSegment, compacted},
	} {
		t.Run(name, func(t *testing.T) {
			summary, files, err := backedUp(test.segment, test.log)
			if err != nil {
				t.Fatal(err)
			}
			copied := fmt.Sprintf("%08d.log", test.segment)
			if len(files) != 1 || !bytes.Equal(files[copied], test.log) {
				t.Fatalf("the destination holds %d files, and %s differs from the source", len(files), copied)
			}
			if verified, err := verifyBytes(test.segment, test.log); err != nil || verified != summary {
				t.Fatalf("the backup returned %v and verify returned %v, %v", summary, verified, err)
			}
			source, err := openOn(newMemoryFileSystem(map[string][]byte{copied: test.log}), "d")
			if err != nil {
				t.Fatal(err)
			}
			want, err := contents(source)
			if err != nil {
				t.Fatal(err)
			}
			store, err := openGuarded(newMemoryFileSystem(files), "b")
			if err != nil {
				t.Fatal(err)
			}
			if found, err := contents(store); err != nil || !maps.Equal(found, want) || store.sequence != summary.Sequence {
				t.Fatalf("the restored store holds %s with sequence %d, %v, and the source holds %s with sequence %d", short(found), store.sequence, err, short(want), summary.Sequence)
			}
		})
	}
}

// TestBackupStopsAtTheLastMarker gives the backup a segment whose end is a commit that awaits its marker,
// a commit and a partially written marker, a partially written commit, a header, and zeros. It must copy the records through the last marker.
func TestBackupStopsAtTheLastMarker(t *testing.T) {
	valid := validLog()
	_, ends, _ := referenceReplay(valid)
	last := len(ends) - 1
	commit := valid[ends[last-2]:ends[last-1]]
	for name, test := range map[string]struct {
		log       []byte
		backupEnd int
	}{
		"a commit without its marker":             {valid[:ends[last-1]], ends[last-2]},
		"a commit and a partially written marker": {valid[:ends[last]-1], ends[last-2]},
		"a partially written commit":              {append(bytes.Clone(valid[:ends[last]]), commit[:len(commit)/2]...), ends[last]},
		"a header alone":                          {append(bytes.Clone(valid[:ends[last]]), commit[:headerBytes]...), ends[last]},
		"zeros":                                   {append(bytes.Clone(valid[:ends[last]]), make([]byte, 40)...), ends[last]},
	} {
		t.Run(name, func(t *testing.T) {
			summary, files, err := backedUp(0, test.log)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(files["00000000.log"], valid[:test.backupEnd]) || summary.Size != int64(test.backupEnd) || len(files) != 1 {
				t.Fatalf("the copy holds %d bytes, the summary %d, and the last marker ends at %d", len(files["00000000.log"]), summary.Size, test.backupEnd)
			}
		})
	}
}

// TestBackupRefusesDamage flips the first bit of each record's header in a valid log but the last marker's. The
// backup must fail and leave the destination empty, as it does for a directory that holds no segment.
func TestBackupRefusesDamage(t *testing.T) {
	valid := validLog()
	_, ends, _ := referenceReplay(valid)
	for entry := 0; entry < len(ends)-2; entry++ {
		damaged := bytes.Clone(valid)
		damaged[ends[entry]] ^= 1
		if summary, files, err := backedUp(0, damaged); err == nil || len(files) > 0 {
			t.Fatalf("flipping a bit of record %d gave the summary %v, the files %d, and the error %v", entry, summary, len(files), err)
		}
	}
	if _, err := backupOn(newMemoryFileSystem(nil), newMemoryFileSystem(nil), "d", "b"); err == nil {
		t.Fatal("a directory with no segment gave no error")
	}
}

// TestBackupNeedsAnEmptyDestination gives the backup a destination that holds a file, and a source that holds
// two segments, of which the newest must be the one it copies.
func TestBackupNeedsAnEmptyDestination(t *testing.T) {
	valid := validLog()
	nonEmptyDestination := newMemoryFileSystem(map[string][]byte{"other": {1}})
	if _, err := backupOn(newMemoryFileSystem(map[string][]byte{"00000000.log": valid}), nonEmptyDestination, "d", "b"); err == nil || len(nonEmptyDestination.volatile()) != 1 {
		t.Fatalf("a backup into a directory that holds a file returned %v and left %d files", err, len(nonEmptyDestination.volatile()))
	}
	compactedSegment, compacted := compactedLog(t)
	two := newMemoryFileSystem(map[string][]byte{"00000000.log": valid, fmt.Sprintf("%08d.log", compactedSegment): compacted})
	destination := newMemoryFileSystem(nil)
	if summary, err := backupOn(two, destination, "d", "b"); err != nil || summary.Segment != compactedSegment || len(destination.volatile()) != 1 {
		t.Fatalf("a backup from two segments returned %v, %v, and left %d files", summary, err, len(destination.volatile()))
	}
}

// TestBackupOnDisk backs up a store that stays open on the real disk and checks the copy's name, its mode, and
// that it verifies.
func TestBackupOnDisk(t *testing.T) {
	data, to := t.TempDir(), t.TempDir()
	store, err := Open(data)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for i := range 20 {
		if err := commitStep(store, writerStep(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	summary, err := Backup(data, to)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(to)
	if err != nil || len(entries) != 1 || entries[0].Name() != "00000000.log" {
		t.Fatalf("the destination holds %v, %v", entries, err)
	}
	if fileInformation, err := entries[0].Info(); err != nil || fileInformation.Mode().Perm() != 0o600 || fileInformation.Size() != summary.Size {
		t.Fatalf("the copy has the mode %v and size %d, %v, and the summary says %d bytes", fileInformation.Mode(), fileInformation.Size(), err, summary.Size)
	}
	if verified, err := Verify(to); err != nil || verified != summary || summary.Sequence != 20 {
		t.Fatalf("verify returned %v, %v for the copy of a store at sequence 20, and the backup returned %v", verified, err, summary)
	}
	if _, err := Backup(data, to); err == nil {
		t.Fatal("a second backup into the same directory succeeded")
	}
	if _, err := Backup(data, filepath.Join(to, "missing")); err == nil {
		t.Fatal("a backup into a directory that does not exist succeeded")
	}
}
