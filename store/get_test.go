package store

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
)

func TestExistsFollowsPutsAndDeletes(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	model := map[string]bool{}
	for i, key := range []string{"a", "b", "", "a", "c", "b", "", "a"} {
		model[key] = i%3 != 2
		if err := store.Update(func(transaction *Transaction) error {
			if model[key] {
				transaction.Put([]byte(key), nil)
			} else {
				transaction.Delete([]byte(key))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		store.View(func(reader Reader) error {
			for _, asked := range []string{"a", "b", "c", "", "d"} {
				if reader.Exists([]byte(asked)) != model[asked] {
					t.Errorf("after step %d, Exists(%q) is %v", i, asked, !model[asked])
				}
			}
			return nil
		})
	}
}

// commitRandomly puts or deletes one of 30 keys in the store and in the model, whose entries hold
// the version that the commit gives a put.
func commitRandomly(t *testing.T, store *Store, random *rand.Rand, model map[string]Entry) {
	key := fmt.Sprintf("k%02d", random.IntN(30))
	value := []byte(fmt.Sprint(random.IntN(1000)))
	if err := store.Update(func(transaction *Transaction) error {
		if random.IntN(4) == 0 {
			transaction.Delete([]byte(key))
			delete(model, key)
		} else {
			transaction.Put([]byte(key), value)
			model[key] = Entry{Key: []byte(key), Value: value, Version: store.sequence + 1}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestMultiGetMatchesAMap asks for random keys, present and missing and repeated, after random
// commits.
func TestMultiGetMatchesAMap(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(1, 1))
	model := map[string]Entry{}
	for sequence := uint64(1); sequence <= 200; sequence++ {
		commitRandomly(t, store, random, model)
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
		store.View(func(reader Reader) error {
			entries, missing, err := reader.MultiGet(keys)
			if err != nil || !reflect.DeepEqual(entries, expected) || !reflect.DeepEqual(missing, expectedMissing) {
				t.Fatalf("after commit %d, MultiGet(%q) = %v, %q, %v", sequence, keys, entries, missing, err)
			}
			return nil
		})
	}
}

// TestAppendValueIfVersionDiffersMatchesAMap asks for random keys under the version that an
// earlier read returned, under another version, and for missing keys.
func TestAppendValueIfVersionDiffersMatchesAMap(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(2, 2))
	model, seen := map[string]Entry{}, map[string]uint64{}
	for range 400 {
		commitRandomly(t, store, random, model)
		key := fmt.Sprintf("k%02d", random.IntN(35))
		store.View(func(reader Reader) error {
			value, version, found, err := reader.AppendValueIfVersionDiffers(nil, []byte(key), seen[key])
			expected, held := model[key]
			if expected.Version == seen[key] {
				expected.Value = nil
			}
			if err != nil || found != held || version != expected.Version || !bytes.Equal(value, expected.Value) || (value == nil) != (expected.Value == nil) {
				t.Fatalf("AppendValueIfVersionDiffers(%s, %d) = %q, %d, %v, %v and the model holds %q at version %d", key, seen[key], value, version, found, err, expected.Value, expected.Version)
			}
			seen[key] = version
			return nil
		})
	}
}
