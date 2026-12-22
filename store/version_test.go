package store

import (
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

// TestVersionsSurviveCompactionsAndRestarts compares each key's version with a map after random
// commits, compactions, and restarts, and requires each commit's version to pass every earlier one.
func TestVersionsSurviveCompactionsAndRestarts(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	s, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(8, 8))
	model := map[string]Entry{}
	highest := uint64(0)
	for i := range 600 {
		switch random.IntN(10) {
		case 0:
			if err := s.Compact(); err != nil {
				t.Fatal(err)
			}
		case 1:
			memory = newMemoryFileSystem(memory.volatile())
			if s, err = openOn(memory, "d"); err != nil {
				t.Fatal(err)
			}
		case 2:
			// A store that holds no key keeps its sequence number through the next compaction and restart.
			if err := s.Update(func(transaction *Transaction) error {
				for key := range model {
					transaction.Delete([]byte(key))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			clear(model)
		default:
			commitRandomly(t, s, random, model)
		}
		if s.sequence < highest {
			t.Fatalf("step %d: the sequence number fell from %d to %d", i, highest, s.sequence)
		}
		highest = s.sequence
		var expected []Entry
		for _, key := range slices.Sorted(maps.Keys(model)) {
			expected = append(expected, model[key])
		}
		s.View(func(r Reader) error {
			entries, _, err := r.Scan(Range{}, false, math.MaxInt)
			if err != nil || !slices.EqualFunc(entries, expected, func(a, b Entry) bool { return reflect.DeepEqual(a, b) }) {
				t.Fatalf("step %d: the store holds %v, error %v, and the model holds %v", i, entries, err, expected)
			}
			return nil
		})
	}
}

// TestCommittedSequenceIsTheLastCommit checks the sequence before any commit, after puts, and after a
// commit that deletes a key, which takes a sequence number too.
func TestCommittedSequenceIsTheLastCommit(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	for want, step := range []func(*Transaction){nil, func(transaction *Transaction) { transaction.Put([]byte("a"), nil) }, func(transaction *Transaction) { transaction.Put([]byte("b"), nil) }, func(transaction *Transaction) { transaction.Delete([]byte("a")) }} {
		if step != nil {
			if err := s.Update(func(transaction *Transaction) error { step(transaction); return nil }); err != nil {
				t.Fatal(err)
			}
		}
		s.View(func(r Reader) error {
			if got := r.CommittedSequence(); got != uint64(want) {
				t.Errorf("after %d commits the sequence is %d", want, got)
			}
			return nil
		})
	}
}
