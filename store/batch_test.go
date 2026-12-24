package store

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestBatchMatchesAMap commits one to three random batches at a time and applies each to a map of
// values and versions by the rules of Batch. Some counters hold text, and some sums overflow.
func TestBatchMatchesAMap(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(6, 6))
	model := map[string]Entry{}
	key := func() []byte { return fmt.Append(nil, "k", random.IntN(6)) }
	applications, refusals, failures := 0, 0, 0
	for range 600 {
		// A commit without a change leaves the sequence number, so the next version is the store's.
		sequence := store.sequence + 1
		if err := store.Update(func(transaction *Transaction) error {
			for range 1 + random.IntN(3) {
				var conditions []Condition
				expected := true
				for range random.IntN(3) {
					condition := Condition{Key: key(), Absent: random.IntN(3) == 0}
					held, found := model[string(condition.Key)]
					// Two conditions in three state the model's version, and the third states another.
					if condition.Version = held.Version; random.IntN(3) == 0 {
						condition.Version = uint64(random.IntN(int(sequence)))
					}
					if !condition.Absent && random.IntN(3) == 0 {
						// A value condition names the model's value, the same length with another last byte, a shorter value, or a longer one.
						condition.OnValue, condition.Version, condition.Value = true, 0, bytes.Clone(held.Value)
						switch random.IntN(4) {
						case 1:
							if len(condition.Value) > 0 {
								condition.Value[len(condition.Value)-1] ^= 1
							}
						case 2:
							condition.Value = condition.Value[:len(condition.Value)/2]
						case 3:
							condition.Value = append(condition.Value, 'z')
						}
						expected = expected && found && bytes.Equal(held.Value, condition.Value)
					} else if condition.Absent {
						expected = expected && !found
					} else {
						expected = expected && found && held.Version == condition.Version
					}
					conditions = append(conditions, condition)
				}
				var effects []func() error
				var described []string
				var sums []int64
				after := maps.Clone(model)
				var expectedSums []int64
				expectedFailure := false
				for range random.IntN(4) {
					effectKey := key()
					switch random.IntN(3) {
					case 0:
						value := [][]byte{[]byte("text"), []byte("7"), []byte("-3"), fmt.Append(nil, math.MaxInt64-2), {}}[random.IntN(5)]
						described = append(described, fmt.Sprintf("put %s=%q", effectKey, value))
						effects = append(effects, func() error { transaction.Put(effectKey, value); return nil })
						after[string(effectKey)] = Entry{Value: value, Version: sequence}
					case 1:
						described = append(described, fmt.Sprintf("delete %s", effectKey))
						effects = append(effects, func() error { transaction.Delete(effectKey); return nil })
						delete(after, string(effectKey))
					case 2:
						amount := []int64{1, -1, 5, math.MaxInt64, math.MinInt64}[random.IntN(5)]
						described = append(described, fmt.Sprintf("add %d to %s", amount, effectKey))
						effects = append(effects, func() error {
							sum, err := transaction.Add(effectKey, amount)
							sums = append(sums, sum)
							return err
						})
						counter := new(big.Int)
						if held, found := after[string(effectKey)]; found {
							if _, isInteger := counter.SetString(string(held.Value), 10); !isInteger {
								expectedFailure = true
							}
						}
						if counter.Add(counter, big.NewInt(amount)); !counter.IsInt64() {
							expectedFailure = true
						}
						if !expectedFailure {
							expectedSums = append(expectedSums, counter.Int64())
						}
						after[string(effectKey)] = Entry{Value: []byte(counter.String()), Version: sequence}
					}
				}
				applied, err := transaction.Batch(conditions, func() error {
					for _, effect := range effects {
						if err := effect(); err != nil {
							return err
						}
					}
					return nil
				})
				expectedFailure = expected && expectedFailure
				switch {
				case expectedFailure:
					failures++
					expected, expectedSums, sums = false, nil, nil
				case !expected:
					refusals++
					expectedSums = nil
				default:
					applications++
					model = after
				}
				if applied != expected || errors.Is(err, ErrCounter) != expectedFailure || (err != nil) != expectedFailure || !slices.Equal(sums, expectedSums) {
					t.Fatalf("commit %d: Batch(%+v, %v) = %v, %v with the sums %v, and the model expects %v with %v", sequence, conditions, described, applied, err, sums, expected, expectedSums)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		found := map[string]Entry{}
		store.View(func(reader Reader) error {
			entries, _, err := reader.Scan(Range{}, false, math.MaxInt)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range entries {
				found[string(entry.Key)] = Entry{Value: entry.Value, Version: entry.Version}
			}
			return nil
		})
		if !maps.EqualFunc(found, model, func(entry, otherEntry Entry) bool {
			return string(entry.Value) == string(otherEntry.Value) && entry.Version == otherEntry.Version
		}) {
			t.Fatalf("after commit %d the store holds %v and the model holds %v", sequence, found, model)
		}
	}
	t.Logf("The store applied %d batches, refused %d on a condition, and returned an error for %d.", applications, refusals, failures)
}

// TestVersionConditionReadsNoValue checks that a version condition reads no byte of the log, so its cost does not
// follow the size of the value.
func TestVersionConditionReadsNoValue(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := commitStep(store, step{changes: []change{{key: "big", value: make([]byte, 1<<20)}}}); err != nil {
		t.Fatal(err)
	}
	reads := func() int {
		memory.mutex.Lock()
		defer memory.mutex.Unlock()
		return memory.counts["readat"]
	}
	before := reads()
	for _, testCase := range []struct {
		condition Condition
		applied   bool
	}{
		{Condition{Key: []byte("big"), Version: 1}, true},
		{Condition{Key: []byte("big"), Version: 2}, false},
		{Condition{Key: []byte("big"), Absent: true}, false},
		{Condition{Key: []byte("none"), Absent: true}, true},
		{Condition{Key: []byte("none"), Version: 1}, false},
	} {
		if err := store.Update(func(transaction *Transaction) error {
			applied, err := transaction.Batch([]Condition{testCase.condition}, func() error { return nil })
			if applied != testCase.applied {
				t.Errorf("the condition %+v applied is %v, want %v", testCase.condition, applied, testCase.applied)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	if after := reads(); after != before {
		t.Errorf("the conditions made %d positioned reads of the log", after-before)
	}
}

// TestValueConditionReadsOnlyEqualLengths requires a value condition to read a file only when the key's length
// equals the condition's and is above 0.
func TestValueConditionReadsOnlyEqualLengths(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := commitStep(store, step{changes: []change{{key: "big", value: make([]byte, 1<<20)}, {key: "empty", value: nil}}}); err != nil {
		t.Fatal(err)
	}
	// The tree takes the values, and the lookup of a key caches the leaf that the conditions look in.
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	store.View(func(reader Reader) error {
		reader.Exists([]byte("big"))
		return nil
	})
	reads := func() int {
		memory.mutex.Lock()
		defer memory.mutex.Unlock()
		return memory.counts["readat"]
	}
	for _, testCase := range []struct {
		key, value string
		applied    bool
		read       bool
	}{
		{"big", "", false, false},
		{"big", string(make([]byte, 1<<20)), true, true},
		{"big", string(make([]byte, 1<<20-1)) + "x", false, true},
		{"none", "", false, false},
		{"empty", "", true, false},
		{"empty", "x", false, false},
	} {
		before := reads()
		if err := store.Update(func(transaction *Transaction) error {
			applied, err := transaction.Batch([]Condition{{Key: []byte(testCase.key), OnValue: true, Value: []byte(testCase.value)}}, func() error { return nil })
			if applied != testCase.applied {
				t.Errorf("the value condition on %q of %d bytes applied is %v, want %v", testCase.key, len(testCase.value), applied, testCase.applied)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if read := reads() > before; read != testCase.read {
			t.Errorf("the value condition on %q of %d bytes read a file is %v, want %v", testCase.key, len(testCase.value), read, testCase.read)
		}
	}
}

// TestValueConditionSeesTheCommitsOwnChanges checks that a value condition reads a put and a delete of the same commit.
func TestValueConditionSeesTheCommitsOwnChanges(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		holds := func(key, value string) bool {
			applied, err := transaction.Batch([]Condition{{Key: []byte(key), OnValue: true, Value: []byte(value)}}, func() error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			return applied
		}
		transaction.Put([]byte("k"), []byte("one"))
		if !holds("k", "one") || holds("k", "two") {
			t.Error("a value condition does not see the commit's put")
		}
		transaction.Put([]byte("k"), nil)
		if !holds("k", "") || holds("k", "one") {
			t.Error("a value condition does not see the commit's second put")
		}
		transaction.Delete([]byte("k"))
		if holds("k", "") || holds("k", "one") {
			t.Error("a value condition holds on a key that the commit deleted")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
