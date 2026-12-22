package store

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"testing"
)

// pull copies what the primary holds into the follower through ReadLog and AppendLog in chunks of at most
// most bytes, and through a segment copy when the primary's segment changed. A segment copy that the primary's
// next compaction outdates is dropped, and the next round starts another.
func pull(primary, follower *Store, most int) error {
	for range 100000 {
		position, err := follower.LogPosition()
		if err != nil {
			return err
		}
		read, err := primary.ReadLog(position.Segment, position.Size, position.Tail, most)
		if err != nil {
			return err
		}
		switch read.State {
		case LogDiverged:
			return errors.New("the follower's log belongs to another history than the primary's")
		case LogSegmentGone:
			segmentCopy, err := follower.BeginSegmentCopy(read.Segment)
			if err != nil {
				return err
			}
			for !segmentCopy.Complete() {
				_, size, tail := segmentCopy.Position()
				part, err := primary.ReadLog(read.Segment, size, tail, most)
				if err != nil || part.State != LogData || len(part.Data) == 0 {
					segmentCopy.Abort()
					if err == nil && part.State != LogSegmentGone {
						err = fmt.Errorf("the primary answered state %d with %d bytes before the segment copy was complete", part.State, len(part.Data))
					}
					if err != nil {
						return err
					}
					break
				}
				if err := segmentCopy.Append(part.Data); err != nil {
					segmentCopy.Abort()
					return err
				}
			}
			if segmentCopy.Complete() {
				if err := segmentCopy.Finish(); err != nil {
					return err
				}
			}
		default:
			if len(read.Data) == 0 {
				return nil
			}
			if err := follower.AppendLog(read.Data); err != nil {
				return err
			}
		}
	}
	return errors.New("the pull runs past its round limit")
}

// TestFollowerEqualsPrimary pulls after each step of a workload, in chunks of several sizes, and requires
// the follower's contents, sequence number, and log bytes to equal the primary's and to survive a restart.
func TestFollowerEqualsPrimary(t *testing.T) {
	segmentCopies := 0
	for seed := uint64(1); seed <= 3; seed++ {
		for _, most := range []int{1, 100, 1 << 20} {
			primaryMemory, followerMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
			primary, err := openOn(primaryMemory, "d")
			if err != nil {
				t.Fatal(err)
			}
			follower, err := openOn(followerMemory, "f")
			if err != nil {
				t.Fatal(err)
			}
			for i, workloadStep := range workload(seed) {
				segment := primary.segment
				if primary, err = runStep(primary, primaryMemory, workloadStep); err != nil && err != errCondition {
					t.Fatalf("step %d: %v", i, err)
				}
				if err := pull(primary, follower, most); err != nil {
					t.Fatalf("workload %d, chunks of %d, step %d (%s): %v", seed, most, i, workloadStep.name, err)
				}
				segmentCopies += int(follower.segment - segment)
				if i%5 == 4 {
					follower.Close()
					if follower, err = openGuarded(followerMemory, "f"); err != nil {
						t.Fatal(err)
					}
				}
				want, _ := contents(primary)
				got, err := contents(follower)
				if err != nil || !maps.Equal(got, want) || follower.sequence != primary.sequence || follower.segment != primary.segment ||
					!bytes.Equal(logOf(followerMemory, follower), logOf(primaryMemory, primary)) {
					t.Fatalf("workload %d, chunks of %d, step %d (%s): the follower holds %s at sequence %d, segment %d, and the primary %s at %d, %d (%v)",
						seed, most, i, workloadStep.name, short(got), follower.sequence, follower.segment, short(want), primary.sequence, primary.segment, err)
				}
			}
		}
	}
	if segmentCopies == 0 {
		t.Fatal("no compaction made a follower take a new segment")
	}
	t.Logf("The followers took %d new segments after compactions of the primary.", segmentCopies)
}

// TestAppendLogRefusesWhatItCannotVerify gives a follower chunks that break each check and requires that
// each leaves the follower as it was and that the follower then accepts the right chunk.
func TestAppendLogRefusesWhatItCannotVerify(t *testing.T) {
	primaryMemory, followerMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
	primary, _ := openOn(primaryMemory, "d")
	follower, _ := openOn(followerMemory, "f")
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
		encoded, _ := encodeRecord(1, []change{{key: key, value: []byte(value)}}, chainedChecksum)
		return encoded
	}
	for name, chunk := range map[string][]byte{
		"a flipped byte":                       flipped,
		"a flipped length":                     flippedLength,
		"a record of another chained checksum": record(12345, "x", "y"),
		"a record that continues segment 1":    record(1, "k0", "value0"),
		"a chunk that skips a record":          records[ends[0]:cutAt],
		"a chunk that ends inside a record":    records[:cutAt-1],
		"a chunk that ends inside a header":    records[:ends[0]+5],
		"bytes after the records":              append(bytes.Clone(records[:cutAt]), 0),
	} {
		before, sequence := bytes.Clone(logOf(followerMemory, follower)), follower.sequence
		writes := followerMemory.counts["write"]
		if err := follower.AppendLog(chunk); err == nil {
			t.Errorf("%s: the follower accepted the chunk", name)
		}
		if got, _ := contents(follower); len(got) != 0 || follower.sequence != sequence || !bytes.Equal(logOf(followerMemory, follower), before) || followerMemory.counts["write"] != writes {
			t.Errorf("%s: the refused chunk changed the follower", name)
		}
	}
	if err := follower.AppendLog(records[:cutAt]); err != nil {
		t.Fatalf("the follower refused the right chunk: %v", err)
	}
	if err := pull(primary, follower, 1<<20); err != nil {
		t.Fatal(err)
	}
	if want, _ := contents(primary); len(want) != 4 {
		t.Fatalf("the primary holds %d keys", len(want))
	} else if got, _ := contents(follower); !maps.Equal(got, want) {
		t.Fatalf("the follower holds %s and the primary %s", short(got), short(want))
	}
}

// TestAppendLogWritesOneRecordPerSync counts the syncs of a chunk of five commits. Each commit's record is
// the last bytes of its write and the last marker has a write of its own, so six writes and six syncs follow.
func TestAppendLogWritesOneRecordPerSync(t *testing.T) {
	primaryMemory, followerMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
	primary, _ := openOn(primaryMemory, "d")
	follower, _ := openOn(followerMemory, "f")
	for i := range 5 {
		commitStep(primary, step{changes: []change{{key: fmt.Sprint("k", i), value: []byte("v")}}})
	}
	writes, syncs := followerMemory.counts["write"], followerMemory.counts["sync"]
	if err := pull(primary, follower, 1<<20); err != nil {
		t.Fatal(err)
	}
	if followerMemory.counts["write"]-writes != 6 || followerMemory.counts["sync"]-syncs != 6 {
		t.Fatalf("five commits took %d writes and %d syncs, and the test expects six of each", followerMemory.counts["write"]-writes, followerMemory.counts["sync"]-syncs)
	}
}

// TestSegmentCopy checks the steps of a segment copy: it is incomplete until the first marker, Finish
// refuses it then, Abort removes its file, and a finished one leaves a single segment.
func TestSegmentCopy(t *testing.T) {
	primaryMemory, followerMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
	primary, _ := openOn(primaryMemory, "d")
	follower, _ := openOn(followerMemory, "f")
	for i := range 20 {
		commitStep(primary, step{changes: []change{{key: fmt.Sprint("k", i), value: make([]byte, 200)}}})
	}
	pull(primary, follower, 1<<20)
	if err := primary.Compact(); err != nil {
		t.Fatal(err)
	}
	read, _ := primary.ReadLog(0, 0, nil, 1<<20)
	if read.State != LogSegmentGone {
		t.Fatalf("the old segment answers state %d", read.State)
	}
	segmentCopy, err := follower.BeginSegmentCopy(read.Segment)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := primary.ReadLog(read.Segment, 0, nil, 1)
	if err := segmentCopy.Append(first.Data); err != nil || segmentCopy.Complete() {
		t.Fatalf("the first record of the base appended with %v and left Complete as %v", err, segmentCopy.Complete())
	}
	if err := segmentCopy.Finish(); err == nil {
		t.Fatal("Finish took a segment copy that ends before the first marker")
	}
	segmentCopy.Abort()
	if _, held := followerMemory.volatile()["00000001.log.tmp"]; held {
		t.Fatal("Abort left the temporary file")
	}
	if got, _ := contents(follower); len(got) != 20 || follower.segment != 0 {
		t.Fatal("an aborted segment copy changed the follower")
	}
	if err := pull(primary, follower, 500); err != nil {
		t.Fatal(err)
	}
	names := followerMemory.volatile()
	if _, held := names["00000000.log"]; held || len(names) != 2 || follower.segment != 1 {
		t.Fatalf("after the segment copy the follower's files are %d and its segment is %d", len(names), follower.segment)
	}
}
