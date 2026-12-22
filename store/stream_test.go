package store

import (
	"bytes"
	"fmt"
	"testing"
)

// logOf returns the bytes of a store's segment on a memory disk.
func logOf(memory *memoryFileSystem, store *Store) []byte {
	return memory.volatile()[fmt.Sprintf("%08d.log", store.segment)]
}

// TestReadLogStates asks for each state that ReadLog answers.
func TestReadLogStates(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, _ := openOn(memory, "d")
	for _, workloadStep := range workload(1)[:6] {
		commitStep(store, workloadStep)
	}
	full, err := store.ReadLog(0, 0, nil, 1<<20)
	if err != nil || full.State != LogData || int64(len(full.Data)) != store.size || full.Size != store.size || full.Sequence != store.sequence || !bytes.Equal(full.Data, logOf(memory, store)) {
		t.Fatalf("the read from offset 0 returned state %d, %d bytes of %d, sequence %d, %v", full.State, len(full.Data), store.size, full.Sequence, err)
	}
	tail := full.Data[len(full.Data)-headerBytes:]
	for name, ask := range map[string]struct {
		segment uint32
		offset  int64
		tail    []byte
		state   byte
	}{
		"the end of the log":         {0, store.size, tail, LogData},
		"a place past the end":       {0, store.size + 1, tail, LogDiverged},
		"another tail at the end":    {0, store.size, make([]byte, headerBytes), LogDiverged},
		"a short tail":               {0, store.size, tail[:4], LogDiverged},
		"a tail at offset 0":         {0, 0, tail, LogDiverged},
		"no tail past offset 0":      {0, store.size, nil, LogDiverged},
		"an offset inside a header":  {0, 5, tail, LogDiverged},
		"a negative offset":          {0, -1, nil, LogDiverged},
		"another segment":            {1, 0, nil, LogSegmentGone},
		"another segment with place": {7, store.size, tail, LogSegmentGone},
	} {
		if got, err := store.ReadLog(ask.segment, ask.offset, ask.tail, 1<<20); err != nil || got.State != ask.state || (got.State != LogData && len(got.Data) != 0) {
			t.Errorf("%s: state %d with %d bytes, %v, and the test expects state %d", name, got.State, len(got.Data), err, ask.state)
		}
	}
	if err := store.Compact(); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.ReadLog(0, 0, nil, 1<<20); got.State != LogSegmentGone || got.Segment != 1 || got.Size != store.size {
		t.Fatalf("after a compaction the old segment answers state %d, segment %d, size %d", got.State, got.Segment, got.Size)
	}
}

// TestReadLogCutsAtWholeRecords reads in chunks that are smaller than each record and in chunks that end
// inside one, and requires each chunk to hold whole records and the chunks to add up to the log.
func TestReadLogCutsAtWholeRecords(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, _ := openOn(memory, "d")
	commitStep(store, step{changes: []change{{key: "a", value: make([]byte, 300)}, {key: "b", value: []byte("x")}}})
	commitStep(store, step{changes: []change{{key: "c", value: make([]byte, 5000)}}})
	for _, most := range []int{1, 11, 12, 13, 30, 60, 100, 400, 6000, 1 << 20} {
		var collected []byte
		for {
			position := LogPosition{Size: int64(len(collected))}
			if len(collected) > 0 {
				position.Tail = collected[len(collected)-headerBytes:]
			}
			got, err := store.ReadLog(0, position.Size, position.Tail, most)
			if err != nil || got.State != LogData {
				t.Fatalf("chunks of %d: state %d, %v", most, got.State, err)
			}
			if len(got.Data) == 0 {
				break
			}
			if good, err := readRecords(bytes.NewReader(got.Data), 0, checksumAfter(collected), int64(len(got.Data)), func(logRecord) error { return nil }); err != nil || good != int64(len(got.Data)) {
				t.Fatalf("chunks of %d: a chunk is not whole records: %d of %d bytes, %v", most, good, len(got.Data), err)
			}
			collected = append(collected, got.Data...)
		}
		if !bytes.Equal(collected, logOf(memory, store)) {
			t.Fatalf("chunks of %d add up to %d bytes and the log holds %d", most, len(collected), store.size)
		}
	}
}

// checksumAfter returns the chained checksum after the records in a prefix of a segment 0 log.
func checksumAfter(prefix []byte) uint32 {
	chainedChecksum := uint32(0)
	readRecords(bytes.NewReader(prefix), 0, 0, int64(len(prefix)), func(record logRecord) error { chainedChecksum = record.chainedChecksum; return nil })
	return chainedChecksum
}

// TestReadLogStopsAtTheCommittedSize fails the sync of a commit's marker, which leaves the record and its
// marker in the file and the commit unacknowledged, and requires ReadLog to return none of their bytes.
func TestReadLogStopsAtTheCommittedSize(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, _ := openOn(memory, "d")
	commitStep(store, step{changes: []change{{key: "a", value: []byte("one")}}})
	size, syncs := store.size, memory.counts["sync"]
	memory.inject = func(faultCall call) *fault {
		if faultCall.name == "sync" && faultCall.index == syncs+1 {
			return &fault{err: errDiskFault}
		}
		return nil
	}
	if err := commitStep(store, step{changes: []change{{key: "b", value: []byte("two")}}}); err == nil {
		t.Fatal("the commit with a failed sync succeeded")
	}
	if int64(len(logOf(memory, store))) <= size {
		t.Fatal("the failed commit left no bytes in the file past the committed size")
	}
	got, err := store.ReadLog(0, 0, nil, 1<<20)
	if err != nil || int64(len(got.Data)) != size || got.Size != size {
		t.Fatalf("the read returned %d bytes at size %d, and the committed size is %d, %v", len(got.Data), got.Size, size, err)
	}
}

// TestChangedWakesAWaiter requires that a commit, a compaction, an appended chunk, and a segment copy each close the
// channel that Changed returned before them.
func TestChangedWakesAWaiter(t *testing.T) {
	primaryMemory, followerMemory := newMemoryFileSystem(nil), newMemoryFileSystem(nil)
	primary, _ := openOn(primaryMemory, "d")
	follower, _ := openOn(followerMemory, "f")
	closed := func(channel <-chan struct{}) bool {
		select {
		case <-channel:
			return true
		default:
			return false
		}
	}
	for _, event := range []struct {
		name  string
		store *Store
		act   func()
	}{
		{"a commit", primary, func() { commitStep(primary, step{changes: []change{{key: "a", value: []byte("1")}}}) }},
		{"an appended chunk", follower, func() { pull(primary, follower, 1<<20) }},
		{"a compaction", primary, func() { primary.Compact() }},
		{"a segment copy", follower, func() { pull(primary, follower, 1<<20) }},
	} {
		waiting := event.store.Changed()
		if closed(waiting) {
			t.Fatalf("%s: the channel is closed before the event", event.name)
		}
		event.act()
		if !closed(waiting) {
			t.Errorf("%s did not close the channel", event.name)
		}
	}
}
