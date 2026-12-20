package store

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
)

func TestExistsFollowsPutsAndDeletes(t *testing.T) {
	s, err := openOn(newMemFS(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	model := map[string]bool{}
	for i, key := range []string{"a", "b", "", "a", "c", "b", "", "a"} {
		model[key] = i%3 != 2
		if err := s.Update(func(tx *Transaction) error {
			if model[key] {
				tx.Put([]byte(key), nil)
			} else {
				tx.Delete([]byte(key))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		s.View(func(r Reader) error {
			for _, asked := range []string{"a", "b", "c", "", "d"} {
				if r.Exists([]byte(asked)) != model[asked] {
					t.Errorf("after step %d, Exists(%q) is %v", i, asked, !model[asked])
				}
			}
			return nil
		})
	}
}

// TestMultiGetMatchesAMap asks for random keys, present and missing and repeated, after random
// commits.
func TestMultiGetMatchesAMap(t *testing.T) {
	s, err := openOn(newMemFS(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(1, 1))
	model := map[string]Entry{}
	for sequence := uint64(1); sequence <= 200; sequence++ {
		key := fmt.Sprintf("k%02d", random.IntN(30))
		value := []byte(fmt.Sprint(random.IntN(1000)))
		if err := s.Update(func(tx *Transaction) error {
			if random.IntN(4) == 0 {
				tx.Delete([]byte(key))
				delete(model, key)
			} else {
				tx.Put([]byte(key), value)
				model[key] = Entry{Key: []byte(key), Value: value, Version: sequence}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var keys, expectedMissing [][]byte
		var expected []Entry
		for range random.IntN(8) {
			asked := fmt.Sprintf("k%02d", random.IntN(40))
			keys = append(keys, []byte(asked))
			if entry, held := model[asked]; held {
				expected = append(expected, entry)
			} else {
				expectedMissing = append(expectedMissing, []byte(asked))
			}
		}
		s.View(func(r Reader) error {
			entries, missing, err := r.MultiGet(keys)
			if err != nil || !reflect.DeepEqual(entries, expected) || !reflect.DeepEqual(missing, expectedMissing) {
				t.Fatalf("after commit %d, MultiGet(%q) = %v, %q, %v", sequence, keys, entries, missing, err)
			}
			return nil
		})
	}
}
