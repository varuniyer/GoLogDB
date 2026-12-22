package store

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
)

// rangeHolds runs a Batch of one range condition in its own commit and returns whether it held.
func rangeHolds(t *testing.T, s *Store, start, end string, since uint64) (held bool, err error) {
	t.Helper()
	err = s.Update(func(transaction *Transaction) error {
		var err error
		held, err = transaction.Batch([]Condition{{Key: []byte(start), End: []byte(end), OnRange: true, HasEnd: end != "", Since: since}}, func() error { return nil })
		return err
	})
	return held, err
}

func requireRange(t *testing.T, s *Store, start, end string, since uint64, expected bool, why string) {
	t.Helper()
	if held, err := rangeHolds(t, s, start, end, since); err != nil || held != expected {
		t.Errorf("%s: the condition on [%q, %q) since %d gave %v, %v, and %v is expected", why, start, end, since, held, err, expected)
	}
}

func TestRangeConditionSeesPutsDeletesAndInserts(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, s, "a", "c", "e")
	requireRange(t, s, "a", "f", 1, true, "nothing changed after the commit")
	requireRange(t, s, "a", "f", 0, false, "the puts came after 0")
	putKeys(t, s, "c")
	requireRange(t, s, "a", "f", 1, false, "a re-put")
	requireRange(t, s, "a", "f", 2, true, "the sequence of the re-put")
	requireRange(t, s, "d", "f", 1, true, "a re-put outside the range")
	putKeys(t, s, "b")
	requireRange(t, s, "a", "c", 2, false, "an insert into the range")
	requireRange(t, s, "c", "f", 3, true, "an insert before the range")
	deleteKeys(t, s, "e")
	requireRange(t, s, "e", "", 3, false, "a delete in a range without an end")
	requireRange(t, s, "a", "e", 4, true, "a delete at the end key, which the range leaves out")
	requireRange(t, s, "e", "e", 3, true, "a range whose end is its start")
	requireRange(t, s, "f", "a", 0, true, "a start above the end")
	putKeys(t, s, "e")
	deleteKeys(t, s, "e")
	putKeys(t, s, "e")
	requireRange(t, s, "e", "f", 4, false, "a delete and a put again")
	requireRange(t, s, "e", "f", 7, true, "the put again")
}

func TestRangeConditionSeesTheCommitsOwnChanges(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, s, "a", "m")
	since := s.sequence
	if err := s.Update(func(transaction *Transaction) error {
		check := func(start, end string, expected bool, why string) {
			held, err := transaction.Batch([]Condition{{Key: []byte(start), End: []byte(end), OnRange: true, HasEnd: end != "", Since: since}}, func() error { return nil })
			if err != nil || held != expected {
				t.Errorf("%s: the condition on [%q, %q) gave %v, %v, and %v is expected", why, start, end, held, err, expected)
			}
		}
		check("a", "z", true, "an unchanged commit")
		transaction.Put([]byte("b"), nil)
		check("a", "b", true, "a put at the end key")
		check("b", "c", false, "a put in the range")
		transaction.Advance()
		transaction.Delete([]byte("m"))
		check("l", "", false, "a delete in a range without an end")
		check("n", "", true, "a range after the changes")
		// A Batch whose write fails removes its changes, and the check then ignores them.
		transaction.Batch(nil, func() error { transaction.Put([]byte("q"), nil); return errors.New("refused") })
		check("p", "r", true, "the removed put")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRangeConditionRefusesBelowTheMinimumAcceptedSequence(t *testing.T) {
	withDeletedKeysCap(t, 2)
	memory := newMemoryFileSystem(nil)
	s, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, s, "a", "b")
	deleteKeys(t, s, "a")
	deleteKeys(t, s, "b")
	requireRange(t, s, "x", "", 1, true, "a range that nothing touched")
	putKeys(t, s, "c")
	deleteKeys(t, s, "c")
	// The cap dropped the delete at 2, so the minimum is 2.
	requireRange(t, s, "x", "", 1, false, "a sequence below the minimum")
	requireRange(t, s, "x", "", 2, true, "the minimum")
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	requireRange(t, s, "x", "", 3, true, "after a compaction, which keeps the table")
	reopened, err := openOn(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		t.Fatal(err)
	}
	last := s.sequence
	requireRange(t, reopened, "x", "", last-1, false, "the compacted segment's open, below its first record")
	requireRange(t, reopened, "x", "", last, true, "the compacted segment's first record")
}

func TestRangeConditionWithoutACapRefusesNothingAfterACompaction(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, s, "a")
	deleteKeys(t, s, "a")
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	requireRange(t, s, "b", "", 0, true, "a sequence from before the compaction, in a range without a change")
	requireRange(t, s, "a", "b", 1, false, "a sequence before the delete of the range's key")
}

func TestRangeConditionErrors(t *testing.T) {
	defer func(earlier int) { maxScannedKeys = earlier }(maxScannedKeys)
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, s, "a", "b", "c")
	if _, err := rangeHolds(t, s, "a", "", s.sequence+1); !errors.Is(err, ErrFutureSequence) {
		t.Errorf("a sequence after the last commit gave %v", err)
	}
	maxScannedKeys = 4
	if err := s.Update(func(transaction *Transaction) error {
		two := []Condition{{Key: []byte("a"), OnRange: true, Since: 1}, {Key: []byte("a"), OnRange: true, Since: 1}}
		if held, err := transaction.Batch(two[:1], func() error { return nil }); !held || err != nil {
			t.Errorf("three keys under a limit of 4 gave %v, %v", held, err)
		}
		if held, err := transaction.Batch(two, func() error { return nil }); held || !errors.Is(err, ErrScanLimit) {
			t.Errorf("six keys under a limit of 4 gave %v, %v", held, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestRangeConditionMatchesAnOracle commits random changes with restarts and compactions and checks each range
// condition against a list of every change. A condition at or above the minimum holds when no listed change
// in the range is later, a delete takes its commit's last sequence number, and a commit's own changes count.
func TestRangeConditionMatchesAnOracle(t *testing.T) {
	withDeletedKeysCap(t, 30)
	for seed := uint64(1); seed <= 40; seed++ {
		random := rand.New(rand.NewPCG(seed, 7))
		memory := newMemoryFileSystem(nil)
		s, err := openOn(memory, "d")
		if err != nil {
			t.Fatal(err)
		}
		type event struct {
			sequence uint64
			key      string
		}
		var events []event
		key := func() string { return fmt.Sprintf("k%02d", random.IntN(40)) }
		accepted, refused, evicted := 0, 0, 0
		for step := range 300 {
			switch random.IntN(12) {
			case 0:
				memory = newMemoryFileSystem(memory.volatile())
				if s, err = openOn(memory, "d"); err != nil {
					t.Fatal(err)
				}
				continue
			case 1:
				if err := s.Compact(); err != nil {
					t.Fatal(err)
				}
				continue
			}
			base := len(events)
			var inCommit []string
			err := s.Update(func(transaction *Transaction) error {
				for range 1 + random.IntN(5) {
					switch random.IntN(5) {
					case 0:
						transaction.Advance()
					case 1, 2:
						k := key()
						transaction.Put([]byte(k), nil)
						events = append(events, event{transaction.Sequence(), k})
						inCommit = append(inCommit, k)
					case 3:
						k := key()
						transaction.Delete([]byte(k))
						events = append(events, event{0, k})
						inCommit = append(inCommit, k)
					default:
						start, end := key(), key()
						if random.IntN(4) == 0 {
							end = ""
						}
						since := s.sequence - uint64(random.IntN(int(min(s.sequence, 40))+1))
						expected := since >= s.deleted.minimum
						for _, e := range events[:base] {
							if e.sequence > since && e.key >= start && (end == "" || e.key < end) {
								expected = false
							}
						}
						for _, k := range inCommit {
							if k >= start && (end == "" || k < end) {
								expected = false
							}
						}
						held, err := transaction.Batch([]Condition{{Key: []byte(start), End: []byte(end), OnRange: true, HasEnd: end != "", Since: since}}, func() error { return nil })
						if err != nil || held != expected {
							t.Fatalf("seed %d, step %d: the condition on [%q, %q) since %d gave %v, %v with the minimum %d, and %v is expected", seed, step, start, end, since, held, err, s.deleted.minimum, expected)
						}
						if held {
							accepted++
						} else {
							refused++
							if since < s.deleted.minimum {
								evicted++
							}
						}
					}
				}
				for i := base; i < len(events); i++ {
					if events[i].sequence == 0 {
						events[i].sequence = transaction.Sequence()
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		if accepted == 0 || refused == 0 || evicted == 0 {
			t.Fatalf("seed %d accepted %d, refused %d, and %d of those below the minimum", seed, accepted, refused, evicted)
		}
	}
}
