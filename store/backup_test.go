package store

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"testing"
)

// backedUp runs a backup on a memory disk whose store holds a log and an empty tree, into an empty memory
// disk, and returns the destination's files.
func backedUp(log []byte) (Summary, map[string][]byte, error) {
	destination := newMemoryFileSystem(nil)
	summary, err := backupOn(newMemoryFileSystem(withLog(log)), destination, "d", "b")
	return summary, destination.volatile(), err
}

// TestBackupOfAStore requires that a store that verifies is copied to one that opens with the source's
// contents, whose segments equal the source's.
func TestBackupOfAStore(t *testing.T) {
	for name, source := range map[string]map[string][]byte{
		"no bytes":         withLog(nil),
		"a workload's log": withLog(validLog()),
		"checkpoints": func() map[string][]byte {
			memory := newMemoryFileSystem(nil)
			runClean(t, memory, memory, workload(1))
			return memory.volatile()
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			destination := newMemoryFileSystem(nil)
			summary, err := backupOn(newMemoryFileSystem(source), destination, "d", "b")
			if err != nil {
				t.Fatal(err)
			}
			files := destination.volatile()
			for name, data := range files {
				if name != treeName && !bytes.Equal(data, source[name]) {
					t.Errorf("%s differs from the source's", name)
				}
			}
			if verified, err := verifyOn(newMemoryFileSystem(files), "b", treeName); err != nil || verified != summary {
				t.Fatalf("the backup returned %v and verify returned %v, %v", summary, verified, err)
			}
			original, err := openOn(newMemoryFileSystem(source), "d")
			if err != nil {
				t.Fatal(err)
			}
			want, err := contents(original)
			if err != nil {
				t.Fatal(err)
			}
			store, err := openGuarded(newMemoryFileSystem(files), "b")
			if err != nil {
				t.Fatal(err)
			}
			if found, err := contents(store); err != nil || !maps.Equal(found, want) || store.sequence != summary.Sequence || summary.Keys != len(want) {
				t.Fatalf("the restored store holds %s with sequence %d, %v, and the source holds %s, and the summary is %v", short(found), store.sequence, err, short(want), summary)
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
			summary, files, err := backedUp(test.log)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(files["00000000.log"], valid[:test.backupEnd]) || summary.Size != int64(len(files[treeName])+test.backupEnd) || len(files) != 2 {
				t.Fatalf("the copy holds %d bytes of log, the summary %d, and the last marker ends at %d", len(files["00000000.log"]), summary.Size, test.backupEnd)
			}
		})
	}
}

// TestBackupRefusesDamage flips the first bit of each record's header in a valid log but the last marker's. The
// backup must fail and leave the destination empty, as it does for an empty directory.
func TestBackupRefusesDamage(t *testing.T) {
	valid := validLog()
	_, ends, _ := referenceReplay(valid)
	for entry := 0; entry < len(ends)-2; entry++ {
		damaged := bytes.Clone(valid)
		damaged[ends[entry]] ^= 1
		if summary, files, err := backedUp(damaged); err == nil || len(files) > 0 {
			t.Fatalf("flipping a bit of record %d gave the summary %v, the files %d, and the error %v", entry, summary, len(files), err)
		}
	}
	if _, err := backupOn(newMemoryFileSystem(nil), newMemoryFileSystem(nil), "d", "b"); err == nil {
		t.Fatal("an empty directory gave no error")
	}
}

// TestBackupNeedsAnEmptyDestination gives the backup a destination that holds a file.
func TestBackupNeedsAnEmptyDestination(t *testing.T) {
	nonEmptyDestination := newMemoryFileSystem(map[string][]byte{"other": {1}})
	if _, err := backupOn(newMemoryFileSystem(withLog(validLog())), nonEmptyDestination, "d", "b"); err == nil || len(nonEmptyDestination.volatile()) != 1 {
		t.Fatalf("a backup into a directory that holds a file returned %v and left %d files", err, len(nonEmptyDestination.volatile()))
	}
}

// TestBackupOnDisk backs up a store that stays open on the real disk and checks the copied files' names and
// modes and that the copy verifies.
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
	if err != nil || len(entries) != 2 || entries[0].Name() != "00000000.log" || entries[1].Name() != treeName {
		t.Fatalf("the destination holds %v, %v", entries, err)
	}
	size := int64(0)
	for _, entry := range entries {
		fileInformation, err := entry.Info()
		if err != nil || fileInformation.Mode().Perm() != 0o600 {
			t.Fatalf("a copy has the mode %v, %v", fileInformation.Mode(), err)
		}
		size += fileInformation.Size()
	}
	if size != summary.Size {
		t.Fatalf("the copies hold %d bytes, and the summary says %d", size, summary.Size)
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

// TestBackupRefusesAShortEarlierSegment damages the end of a segment that an empty one follows. The source
// refuses to open, and a backup of it must fail and leave the destination empty.
func TestBackupRefusesAShortEarlierSegment(t *testing.T) {
	valid := validLog()
	flippedMarker := bytes.Clone(valid)
	flippedMarker[len(valid)-1] ^= 1
	for name, log := range map[string][]byte{"a cut marker": valid[:len(valid)-1], "a flipped marker": flippedMarker, "no marker": valid[:len(valid)-headerBytes]} {
		files := withLog(log)
		files["00000001.log"] = nil
		if _, err := openOn(newMemoryFileSystem(files), "d"); err == nil {
			t.Fatalf("%s: the source opened", name)
		}
		destination := newMemoryFileSystem(nil)
		if summary, err := backupOn(newMemoryFileSystem(files), destination, "d", "b"); err == nil || len(destination.volatile()) > 0 {
			t.Errorf("%s: the backup returned %v, %v and left %d files", name, summary, err, len(destination.volatile()))
		}
	}
}
