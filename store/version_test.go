package store

import (
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

// TestVersionsSurviveCheckpointsAndRestarts compares each key's version with a map after random
// commits, checkpoints, and restarts, and requires each commit's version to pass every earlier one.
func TestVersionsSurviveCheckpointsAndRestarts(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(8, 8))
	model := map[string]Entry{}
	highest := uint64(0)
	for i := range 600 {
		switch random.IntN(10) {
		case 0:
			if err := store.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		case 1:
			memory = newMemoryFileSystem(memory.volatile())
			if store, err = openOn(memory, "d"); err != nil {
				t.Fatal(err)
			}
		case 2:
			// A store that holds no key keeps its sequence number through the next checkpoint and restart.
			if err := store.Update(func(transaction *Transaction) error {
				for key := range model {
					transaction.Delete([]byte(key))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			clear(model)
		default:
			commitRandomly(t, store, random, model)
		}
		if store.sequence < highest {
			t.Fatalf("step %d: the sequence number fell from %d to %d", i, highest, store.sequence)
		}
		highest = store.sequence
		var expected []Entry
		for _, key := range slices.Sorted(maps.Keys(model)) {
			expected = append(expected, model[key])
		}
		store.View(func(reader Reader) error {
			entries, _, err := reader.Scan(Range{}, false, math.MaxInt)
			if err != nil || !slices.EqualFunc(entries, expected, func(entry, otherEntry Entry) bool { return reflect.DeepEqual(entry, otherEntry) }) {
				t.Fatalf("step %d: the store holds %v, error %v, and the model holds %v", i, entries, err, expected)
			}
			return nil
		})
	}
}

// TestCommittedSequenceIsTheLastCommit checks the sequence before any commit, after puts, and after a
// commit that deletes a key, which takes a sequence number too.
func TestCommittedSequenceIsTheLastCommit(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	for want, step := range []func(*Transaction){nil, func(transaction *Transaction) { transaction.Put([]byte("a"), nil) }, func(transaction *Transaction) { transaction.Put([]byte("b"), nil) }, func(transaction *Transaction) { transaction.Delete([]byte("a")) }} {
		if step != nil {
			if err := store.Update(func(transaction *Transaction) error { step(transaction); return nil }); err != nil {
				t.Fatal(err)
			}
		}
		store.View(func(reader Reader) error {
			if got := reader.CommittedSequence(); got != uint64(want) {
				t.Errorf("after %d commits the sequence is %d", want, got)
			}
			return nil
		})
	}
}
