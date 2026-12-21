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

func (m *readSetModel) clone() *readSetModel {
	return &readSetModel{maps.Clone(m.values), maps.Clone(m.versions), maps.Clone(m.changedAt)}
}

func (m *readSetModel) put(key, value string, sequence uint64) {
	m.values[key], m.versions[key], m.changedAt[key] = value, sequence, sequence
}

func (m *readSetModel) delete(key string, sequence uint64) {
	delete(m.values, key)
	delete(m.versions, key)
	m.changedAt[key] = sequence
}

// holds is the model's answer for a condition against the commit so far.
func (m *readSetModel) holds(c Condition) bool {
	if !c.OnRange {
		_, found := m.values[string(c.Key)]
		return found != c.Absent && (c.Absent || m.versions[string(c.Key)] == c.Version)
	}
	for key, at := range m.changedAt {
		if key >= string(c.Key) && (!c.HasEnd || key < string(c.End)) && at > c.Since {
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

func (m *readSetModel) apply(w readWrite, sequence uint64) {
	switch w.kind {
	case 'p':
		m.put(w.key, w.value, sequence)
	case 'd':
		m.delete(w.key, sequence)
	default:
		for _, key := range firstKeysInRange(m.values, w.key, w.end, w.hasEnd, w.limit) {
			m.delete(key, sequence)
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
	memory := newMemFS(nil)
	s, err := openGuarded(memory, "d")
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
		m := reading{versions: maps.Clone(model.versions)}
		s.View(func(r Reader) error { m.sequence = r.CommittedSequence(); return nil })
		return m
	}
	condition := func() Condition {
		earlier := readings[random.IntN(len(readings))]
		switch random.IntN(6) {
		case 0:
			return Condition{Key: []byte(key()), Absent: true}
		case 1:
			k := key()
			return Condition{Key: []byte(k), Version: earlier.versions[k]}
		case 2:
			return Condition{Key: []byte(key()), Version: uint64(random.IntN(40))}
		default:
			start, end, hasEnd := bounds()
			return Condition{Key: []byte(start), OnRange: true, End: []byte(end), HasEnd: hasEnd, Since: earlier.sequence}
		}
	}
	batch := func() (b readBatch) {
		for range random.IntN(3) {
			b.conditions = append(b.conditions, condition())
		}
		for range random.IntN(4) {
			switch random.IntN(6) {
			case 0, 1, 2:
				b.writes = append(b.writes, readWrite{kind: 'p', key: key(), value: fmt.Sprint(random.IntN(1000))})
			case 3, 4:
				b.writes = append(b.writes, readWrite{kind: 'd', key: key()})
			default:
				start, end, hasEnd := bounds()
				b.writes = append(b.writes, readWrite{kind: 'r', key: start, end: end, hasEnd: hasEnd, limit: random.IntN(5)})
			}
		}
		b.failWrite = random.IntN(8) == 0
		return b
	}
	readings = append(readings, take())
	for i := range operations {
		when := fmt.Sprintf("seed %d, operation %d", seed, i)
		switch r := random.IntN(100); {
		case r < 8:
			if readings = append(readings, take()); len(readings) > 10 {
				readings = slices.Delete(readings, 0, 1)
			}
		case r < 78:
			minimum := s.deleted.minimum
			working, sequence := model.clone(), take().sequence+1
			err := s.Update(func(tx *Transaction) error {
				batches := 1 + random.IntN(3)
				if lowered {
					batches = 1
				}
				for range batches {
					b := batch()
					if lowered {
						b.writes = onlyOneDeletion(b.writes)
					}
					expected := true
					lenient := false
					for _, c := range b.conditions {
						expected = expected && working.holds(c)
						lenient = lenient || c.OnRange && c.Since < minimum
					}
					drawn := working.clone()
					applied, err := tx.Batch(b.conditions, func() error {
						for _, w := range b.writes {
							switch w.kind {
							case 'p':
								tx.Put([]byte(w.key), []byte(w.value))
							case 'd':
								tx.Delete([]byte(w.key))
							default:
								tx.DeleteRange(Range{Start: []byte(w.key), End: []byte(w.end), HasEnd: w.hasEnd}, w.limit)
							}
						}
						if b.failWrite {
							return errReadBatch
						}
						return nil
					})
					switch {
					case err != nil && (!errors.Is(err, errReadBatch) || !expected):
						return fmt.Errorf("%s: a batch returned %v", when, err)
					case applied && !expected:
						return fmt.Errorf("%s: the store accepted conditions %+v that the model refuses", when, b.conditions)
					case !applied && expected && !lenient && err == nil:
						return fmt.Errorf("%s: the store refused conditions %+v that the model accepts at or above the minimum %d", when, b.conditions, minimum)
					case !applied && err == nil:
						refusals++
					}
					if applied {
						accepted++
						for _, w := range b.writes {
							working.apply(w, sequence)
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
		case r < 84:
			if err := s.Compact(); err != nil {
				return restarts, accepted, refusals, fmt.Errorf("%s: compact: %w", when, err)
			}
		default:
			s.Close()
			restarts++
			if s, err = openGuarded(memory, "d"); err != nil {
				return restarts, accepted, refusals, fmt.Errorf("%s: open: %w", when, err)
			}
		}
		found, err := contents(s)
		if err != nil || !maps.Equal(found, model.values) {
			return restarts, accepted, refusals, fmt.Errorf("%s: the store holds %s and the model %s (%v)", when, short(found), short(model.values), err)
		}
		var versionErr error
		s.View(func(r Reader) error {
			for k, v := range model.versions {
				if _, version, _, _ := r.Get([]byte(k)); version != v {
					versionErr = fmt.Errorf("%s: %s is at version %d and the model holds %d", when, k, version, v)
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

// onlyOneDeletion keeps the first delete or range delete of the writes, because the eviction of the first of
// two deletes of one key at one sequence number removes the table's entry for both.
func onlyOneDeletion(writes []readWrite) (kept []readWrite) {
	deleted := false
	for _, w := range writes {
		if w.kind != 'p' && deleted {
			continue
		}
		deleted = deleted || w.kind != 'p'
		kept = append(kept, w)
	}
	return kept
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
