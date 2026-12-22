package store

import (
	"maps"
	"testing"
)

// TestFailedCompaction fails a requested compaction at each of its calls and then commits again.
func TestFailedCompaction(t *testing.T) {
	steps := []step{
		{name: "commit", changes: []change{{key: "a", value: []byte("first")}, {key: "b", value: make([]byte, 100)}}},
		{name: "commit", changes: []change{{key: "c", value: make([]byte, 100)}, {key: "a", value: []byte("second")}}},
		{name: "commit", changes: []change{{key: "b", isDelete: true}}},
		{name: "compact"},
		{name: "commit", changes: []change{{key: "d", value: []byte("after the compaction")}}},
		{name: "commit", changes: []change{{key: "a", value: []byte("third")}}},
		{name: "compact"},
		{name: "commit", changes: []change{{key: "e", value: []byte("after the second")}}},
	}
	// The calls of the first compaction are those between the counts before and after it.
	before, after := map[string]int{}, map[string]int{}
	clean := newMemoryFileSystem(nil)
	store, _ := openOn(clean, "d")
	for _, workloadStep := range steps[:3] {
		commitStep(store, workloadStep)
	}
	maps.Copy(before, clean.counts)
	if err := store.Compact(); err != nil {
		t.Fatal(err)
	}
	maps.Copy(after, clean.counts)
	points, violations := 0, 0
	for _, injection := range injections {
		for index := before[injection.name]; index < after[injection.name]; index++ {
			memory := newMemoryFileSystem(nil)
			injected := injection.fault
			memory.inject = func(faultCall call) *fault {
				if faultCall.name == injection.name && faultCall.index == index {
					return &injected
				}
				return nil
			}
			points++
			for _, violation := range runFaulted(memory, steps, uint64(index)) {
				violations++
				t.Errorf("%s at call %d of the compaction's %d: %s", injection.label, index-before[injection.name]+1, after[injection.name]-before[injection.name], violation)
			}
		}
	}
	t.Logf("One compaction ran at %d fault points with %d violations.", points, violations)
}
