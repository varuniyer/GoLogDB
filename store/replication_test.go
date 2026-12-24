package store

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"testing"
)

// checkpointCopies counts the copies of a checkpoint that pull finished.
var checkpointCopies int

// pull copies what the primary holds into the replica through ReadLog and AppendLog in chunks of up to most
// bytes, and through a copy of the checkpoint when the primary trimmed the log that the replica needs.
func pull(primary, replica *Store, most int) error {
	retention := primary.Retain()
	defer retention.Release()
	for range 100000 {
		position, err := replica.LogPosition()
		if err != nil {
			return err
		}
		read, err := primary.ReadLog(position.Segment, position.Size, position.Tail, most)
		if err != nil {
			return err
		}
		switch read.State {
		case LogDiverged:
			return errors.New("the replica's log belongs to another history than the primary's")
		case LogTrimmed:
			if err := copyCheckpoint(retention, replica, most); err != nil {
				return err
			}
		default:
			if read.AtEnd(position.Segment) {
				return nil
			}
			if err := replica.AppendLog(read.Segment, read.Data); err != nil {
				return err
			}
		}
	}
	return errors.New("the pull runs past its round limit")
}

func copyCheckpoint(retention *Retention, replica *Store, most int) error {
	checkpointCopy, err := replica.BeginCheckpointCopy()
	if err != nil {
		return err
	}
	for {
		part, err := retention.ReadCheckpoint(checkpointCopy.Size(), max(most, 200))
		if err == nil && len(part.Data) == 0 {
			err = errors.New("the image of the checkpoint ends early")
		}
		if err == nil {
			err = checkpointCopy.Append(part.Data)
		}
		if err != nil {
			checkpointCopy.Abort()
			return err
		}
		if checkpointCopy.Size() >= part.Size {
			checkpointCopies++
			return checkpointCopy.Finish()
		}
	}
}

// TestReplicaEqualsPrimary pulls after each step of a workload, in chunks of several sizes, and requires
// the replica's contents, sequence number, and log bytes to equal the primary's and to survive a restart.
func TestReplicaEqualsPrimary(t *testing.T) {
	copies, followed := checkpointCopies, 0
	for seed := uint64(1); seed <= 4; seed++ {
		options := primaryOptions(seed)
		for _, most := range []int{1, 100, 1 << 20} {
			primaryMemory, replicaMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
			primary, err := openOn(primaryMemory, "d", options)
			if err != nil {
				t.Fatal(err)
			}
			replica, err := openOn(replicaMemory, "f")
			if err != nil {
				t.Fatal(err)
			}
			for i, workloadStep := range workload(seed) {
				segment := replica.segment
				primary, err = runStep(primary, primaryMemory, workloadStep, options)
				if err != nil && err != errCondition {
					t.Fatalf("step %d: %v", i, err)
				}
				// With seeds 3 and 4, every second step is left for the next pull, so a pull can meet two checkpoints.
				if i%2 == 1 && seed > 2 {
					continue
				}
				if err := pull(primary, replica, most); err != nil {
					t.Fatalf("workload %d, chunks of %d, step %d (%s): %v", seed, most, i, workloadStep.name, err)
				}
				followed += int(replica.segment - segment)
				if i%5 == 4 {
					replica.Close()
					if replica, err = openGuarded(replicaMemory, "f"); err != nil {
						t.Fatal(err)
					}
				}
				want, _ := contents(primary)
				got, err := contents(replica)
				if err != nil || !maps.Equal(got, want) || replica.sequence != primary.sequence || replica.segment != primary.segment ||
					!bytes.Equal(logOf(replicaMemory, replica), logOf(primaryMemory, primary)) {
					t.Fatalf("workload %d, chunks of %d, step %d (%s): the replica holds %s at sequence %d, segment %d, and the primary %s at %d, %d (%v)",
						seed, most, i, workloadStep.name, short(got), replica.sequence, replica.segment, short(want), primary.sequence, primary.segment, err)
				}
			}
		}
	}
	if checkpointCopies == copies || followed == 0 {
		t.Fatalf("%d copies of a checkpoint ran and the replicas moved %d segments", checkpointCopies-copies, followed)
	}
}

// TestAppendLogRefusesWhatItCannotVerify gives a replica chunks that break each check and requires that
// each leaves the replica as it was and that the replica then accepts the right chunk.
func TestAppendLogRefusesWhatItCannotVerify(t *testing.T) {
	primaryMemory, replicaMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
	primary, _ := openOn(primaryMemory, "d")
	replica, _ := openOn(replicaMemory, "f")
	for i := range 4 {
		commitStep(primary, step{changes: []change{{key: fmt.Sprint("k", i), value: []byte(fmt.Sprint("value", i))}}})
	}
	first, _ := primary.ReadLog(0, 0, nil, 1<<20)
	records := first.Data
	var ends []int
	readRecords(bytes.NewReader(records), 0, 0, int64(len(records)), func(decoded logRecord) error { ends = append(ends, int(decoded.end)); return nil })
	cutAt := ends[1]
	flipped := bytes.Clone(records[:cutAt])
	flipped[cutAt-1] ^= 1
	flippedLength := bytes.Clone(records[:cutAt])
	flippedLength[3] ^= 1
	record := func(chainedChecksum uint32, key, value string) []byte {
		return encodeRecord(1, []change{{key: key, value: []byte(value)}}, chainedChecksum)
	}
	for name, chunk := range map[string][]byte{
		"a flipped byte":                       flipped,
		"a flipped length":                     flippedLength,
		"a record of another chained checksum": record(12345, "x", "y"),
		"a record of another history's start":  record(1, "k0", "value0"),
		"a chunk that skips a record":          records[ends[0]:cutAt],
		"a chunk that ends inside a record":    records[:cutAt-1],
		"a chunk that ends inside a header":    records[:ends[0]+5],
		"bytes after the records":              append(bytes.Clone(records[:cutAt]), 0),
	} {
		before, sequence := bytes.Clone(logOf(replicaMemory, replica)), replica.sequence
		writes := replicaMemory.counts["write"]
		if err := replica.AppendLog(0, chunk); err == nil {
			t.Errorf("%s: the replica accepted the chunk", name)
		}
		if got, _ := contents(replica); len(got) != 0 || replica.sequence != sequence || !bytes.Equal(logOf(replicaMemory, replica), before) || replicaMemory.counts["write"] != writes {
			t.Errorf("%s: the refused chunk changed the replica", name)
		}
	}
	for name, segment := range map[string]uint32{"a segment past the next": 2, "the last segment number": 1<<32 - 1} {
		if err := replica.AppendLog(segment, records[:cutAt]); err == nil {
			t.Errorf("%s: the replica accepted the chunk", name)
		}
	}
	if err := replica.AppendLog(0, records[:cutAt]); err != nil {
		t.Fatalf("the replica refused the right chunk: %v", err)
	}
	if err := pull(primary, replica, 1<<20); err != nil {
		t.Fatal(err)
	}
	if want, _ := contents(primary); len(want) != 4 {
		t.Fatalf("the primary holds %d keys", len(want))
	} else if got, _ := contents(replica); !maps.Equal(got, want) {
		t.Fatalf("the replica holds %s and the primary %s", short(got), short(want))
	}
}

// TestAppendLogWritesOneRecordPerSync counts the syncs of a chunk of five commits. Each commit's record is
// the last bytes of its write and the last marker has a write of its own, so six writes and six syncs follow.
func TestAppendLogWritesOneRecordPerSync(t *testing.T) {
	primaryMemory, replicaMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
	primary, _ := openOn(primaryMemory, "d")
	replica, _ := openOn(replicaMemory, "f")
	for i := range 5 {
		commitStep(primary, step{changes: []change{{key: fmt.Sprint("k", i), value: []byte("v")}}})
	}
	writes, syncs := replicaMemory.counts["write"], replicaMemory.counts["sync"]
	if err := pull(primary, replica, 1<<20); err != nil {
		t.Fatal(err)
	}
	if replicaMemory.counts["write"]-writes != 6 || replicaMemory.counts["sync"]-syncs != 6 {
		t.Fatalf("five commits took %d writes and %d syncs, and the test expects six of each", replicaMemory.counts["write"]-writes, replicaMemory.counts["sync"]-syncs)
	}
}

// TestCheckpointCopy requires that only a complete copy, at the store's sequence or past it, replaces the store.
func TestCheckpointCopy(t *testing.T) {
	primaryMemory, replicaMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
	primary, _ := openOn(primaryMemory, "d", Options{CacheBytes: 1 << 20, CheckpointBytes: 1 << 30})
	replica, _ := openOn(replicaMemory, "f")
	for i := range 20 {
		commitStep(primary, step{changes: []change{{key: fmt.Sprint("k", i), value: make([]byte, 200)}}})
	}
	pull(primary, replica, 1<<20)
	commitStep(primary, step{changes: []change{{key: "more", value: []byte("x")}}})
	if err := primary.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	read, _ := primary.ReadLog(0, 0, nil, 1<<20)
	if read.State != LogTrimmed {
		t.Fatalf("the old segment answers state %d", read.State)
	}
	retention := primary.Retain()
	defer retention.Release()
	part, err := retention.ReadCheckpoint(0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retention.ReadCheckpoint(part.Size+1, 100); err == nil {
		t.Error("a read past the end of the image returned no error")
	}
	checkpointCopy, err := replica.BeginCheckpointCopy()
	if err != nil {
		t.Fatal(err)
	}
	if err := checkpointCopy.Append(part.Data); err != nil {
		t.Fatal(err)
	}
	if err := checkpointCopy.Finish(); err == nil {
		t.Fatal("Finish took an incomplete copy")
	}
	if _, held := replicaMemory.volatile()[temporaryTreeName]; held {
		t.Fatal("the refused copy left the temporary file")
	}
	if got, _ := contents(replica); len(got) != 20 || replica.segment != 0 {
		t.Fatal("an incomplete copy changed the replica")
	}
	if err := copyCheckpoint(retention, replica, 500); err != nil {
		t.Fatal(err)
	}
	names := replicaMemory.volatile()
	if _, held := names["00000000.log"]; held || len(names) != 2 || replica.segment != 1 {
		t.Fatalf("after the copy the replica's files are %d and its segment is %d", len(names), replica.segment)
	}
	if got, _ := contents(replica); len(got) != 21 || replica.sequence != 21 {
		t.Fatalf("after the copy the replica holds %d keys at sequence %d", len(got), replica.sequence)
	}
	commitStep(replica, step{changes: []change{{key: "own", value: []byte("x")}}})
	if err := copyCheckpoint(retention, replica, 500); err == nil {
		t.Fatal("a copy behind the store's commits replaced it")
	}
	if got, _ := contents(replica); len(got) != 22 {
		t.Fatalf("the refused copy left %d keys", len(got))
	}
}
