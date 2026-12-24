package store

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
)

// A readSetModel specifies conditions that name reads. It keeps each key's value and version, and
// for every key that a commit ever changed, the sequence number of the last change, deleted keys included.
type readSetModel struct {
	values    map[string]string
	versions  map[string]uint64
	changedAt map[string]uint64
}

func (model *readSetModel) clone() *readSetModel {
	return &readSetModel{maps.Clone(model.values), maps.Clone(model.versions), maps.Clone(model.changedAt)}
}

func (model *readSetModel) put(key, value string, sequence uint64) {
	model.values[key], model.versions[key], model.changedAt[key] = value, sequence, sequence
}

func (model *readSetModel) delete(key string, sequence uint64) {
	delete(model.values, key)
	delete(model.versions, key)
	model.changedAt[key] = sequence
}

// holds is the model's answer for a condition against the commit so far.
func (model *readSetModel) holds(conditionToCheck Condition) bool {
	if !conditionToCheck.OnRange {
		_, found := model.values[string(conditionToCheck.Key)]
		return found != conditionToCheck.Absent && (conditionToCheck.Absent || model.versions[string(conditionToCheck.Key)] == conditionToCheck.Version)
	}
	for key, at := range model.changedAt {
		if key >= string(conditionToCheck.Key) && (!conditionToCheck.HasEnd || key < string(conditionToCheck.End)) && at > conditionToCheck.Since {
			return false
		}
	}
	return true
}

// A readWrite is one write of a batch: a put, a delete, or a range delete.
type readWrite struct {
	key, value, end string
	hasEnd          bool
	kind            byte
	limit           int
}

func (model *readSetModel) apply(write readWrite, sequence uint64) {
	switch write.kind {
	case 'p':
		model.put(write.key, write.value, sequence)
	case 'd':
		model.delete(write.key, sequence)
	default:
		for _, key := range firstKeysInRange(model.values, write.key, write.end, write.hasEnd, write.limit) {
			model.delete(key, sequence)
		}
	}
}

// A readBatch is a batch of one commit. When failWrite is set, the batch's write returns an error after its writes.
type readBatch struct {
	conditions []Condition
	writes     []readWrite
	failWrite  bool
}

var errReadBatch = errors.New("the test's write fails")

// A reading is a state that the run read earlier: the store's sequence number and each key's version then.
type reading struct {
	sequence uint64
	versions map[string]uint64
}

// runReadSetModel commits random batches of conditions that name reads and compares each outcome with the
// model. Below the minimum accepted sequence the store may refuse a condition that the model accepts,
// and everywhere else the outcomes are equal. A lowered cap limits the deleted-key table.
func runReadSetModel(seed uint64, operations int, lowered bool) (restarts, accepted, refusals int, err error) {
	random := rand.New(rand.NewPCG(seed, 5))
	memory := newMemoryFileSystem(nil)
	store, err := openGuarded(memory, "d")
	if err != nil {
		return 0, 0, 0, err
	}
	model := &readSetModel{map[string]string{}, map[string]uint64{}, map[string]uint64{}}
	var readings []reading
	key := func() string { return fmt.Sprintf("k%02d", random.IntN(14)) }
	// bounds draws a range of two keys in order, which has an end three times in four.
	bounds := func() (start, end string, hasEnd bool) {
		start, end = key(), key()
		if end < start {
			start, end = end, start
		}
		return start, end, random.IntN(4) > 0
	}
	take := func() reading {
		copied := reading{versions: maps.Clone(model.versions)}
		store.View(func(reader Reader) error { copied.sequence = reader.CommittedSequence(); return nil })
		return copied
	}
	condition := func() Condition {
		earlier := readings[random.IntN(len(readings))]
		switch random.IntN(6) {
		case 0:
			return Condition{Key: []byte(key()), Absent: true}
		case 1:
			keyText := key()
			return Condition{Key: []byte(keyText), Version: earlier.versions[keyText]}
		case 2:
			return Condition{Key: []byte(key()), Version: uint64(random.IntN(40))}
		default:
			start, end, hasEnd := bounds()
			return Condition{Key: []byte(start), OnRange: true, End: []byte(end), HasEnd: hasEnd, Since: earlier.sequence}
		}
	}
	batch := func() (generatedBatch readBatch) {
		for range random.IntN(3) {
			generatedBatch.conditions = append(generatedBatch.conditions, condition())
		}
		for range random.IntN(4) {
			switch random.IntN(6) {
			case 0, 1, 2:
				generatedBatch.writes = append(generatedBatch.writes, readWrite{kind: 'p', key: key(), value: fmt.Sprint(random.IntN(1000))})
			case 3, 4:
				generatedBatch.writes = append(generatedBatch.writes, readWrite{kind: 'd', key: key()})
			default:
				start, end, hasEnd := bounds()
				generatedBatch.writes = append(generatedBatch.writes, readWrite{kind: 'r', key: start, end: end, hasEnd: hasEnd, limit: random.IntN(5)})
			}
		}
		generatedBatch.failWrite = random.IntN(8) == 0
		return generatedBatch
	}
	readings = append(readings, take())
	for i := range operations {
		when := fmt.Sprintf("seed %d, operation %d", seed, i)
		switch roll := random.IntN(100); {
		case roll < 8:
			if readings = append(readings, take()); len(readings) > 10 {
				readings = slices.Delete(readings, 0, 1)
			}
		case roll < 78:
			minimum := store.deleted.minimum
			working, sequence := model.clone(), take().sequence+1
			err := store.Update(func(transaction *Transaction) error {
				batches := 1 + random.IntN(3)
				if lowered {
					batches = 1
				}
				for range batches {
					generatedBatch := batch()
					expected := true
					mayBeAccepted := false
					for _, conditionToCheck := range generatedBatch.conditions {
						expected = expected && working.holds(conditionToCheck)
						mayBeAccepted = mayBeAccepted || conditionToCheck.OnRange && conditionToCheck.Since < minimum
					}
					drawn := working.clone()
					applied, err := transaction.Batch(generatedBatch.conditions, func() error {
						for _, write := range generatedBatch.writes {
							switch write.kind {
							case 'p':
								transaction.Put([]byte(write.key), []byte(write.value))
							case 'd':
								transaction.Delete([]byte(write.key))
							default:
								transaction.DeleteRange(Range{Start: []byte(write.key), End: []byte(write.end), HasEnd: write.hasEnd}, write.limit)
							}
						}
						if generatedBatch.failWrite {
							return errReadBatch
						}
						return nil
					})
					switch {
					case err != nil && (!errors.Is(err, errReadBatch) || !expected):
						return fmt.Errorf("%s: a batch returned %v", when, err)
					case applied && !expected:
						return fmt.Errorf("%s: the store accepted conditions %+v that the model refuses", when, generatedBatch.conditions)
					case !applied && expected && !mayBeAccepted && err == nil:
						return fmt.Errorf("%s: the store refused conditions %+v that the model accepts at or above the minimum %d", when, generatedBatch.conditions, minimum)
					case !applied && err == nil:
						refusals++
					}
					if applied {
						accepted++
						for _, write := range generatedBatch.writes {
							working.apply(write, sequence)
						}
					} else {
						working = drawn
					}
				}
				model = working
				return nil
			})
			if err != nil {
				return restarts, accepted, refusals, err
			}
		case roll < 84:
			if err := store.Checkpoint(); err != nil {
				return restarts, accepted, refusals, fmt.Errorf("%s: checkpoint: %w", when, err)
			}
		default:
			store.Close()
			restarts++
			if store, err = openGuarded(memory, "d"); err != nil {
				return restarts, accepted, refusals, fmt.Errorf("%s: open: %w", when, err)
			}
		}
		found, err := contents(store)
		if err != nil || !maps.Equal(found, model.values) {
			return restarts, accepted, refusals, fmt.Errorf("%s: the store holds %s and the model %s (%v)", when, short(found), short(model.values), err)
		}
		var versionErr error
		store.View(func(reader Reader) error {
			for keyText, value := range model.versions {
				if _, version, _, _ := reader.Get([]byte(keyText)); version != value {
					versionErr = fmt.Errorf("%s: %s is at version %d and the model holds %d", when, keyText, version, value)
				}
			}
			return nil
		})
		if versionErr != nil {
			return restarts, accepted, refusals, versionErr
		}
	}
	return restarts, accepted, refusals, nil
}

// TestReadSetModel runs the model on fixed seeds with the default table and with a table of 6 entries,
// whose eviction raises the minimum accepted sequence.
func TestReadSetModel(t *testing.T) {
	for name, lowered := range map[string]bool{"default table": false, "table of 6": true} {
		t.Run(name, func(t *testing.T) {
			if lowered {
				withDeletedKeysCap(t, 6)
			}
			restarts, accepted, refusals := 0, 0, 0
			for seed := uint64(1); seed <= 150; seed++ {
				n, applied, refused, err := runReadSetModel(seed, 300, lowered)
				restarts, accepted, refusals = restarts+n, accepted+applied, refusals+refused
				if err != nil {
					t.Error(err)
				}
			}
			if restarts == 0 || accepted < 1000 || refusals < 1000 {
				t.Fatalf("the runs held %d restarts, %d accepted batches, and %d refused batches", restarts, accepted, refusals)
			}
			t.Logf("150 seeds of 300 operations ran with %d restarts, %d accepted batches, and %d refused batches.", restarts, accepted, refusals)
		})
	}
}
