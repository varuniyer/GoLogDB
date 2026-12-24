package store

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestIndexMatchesMap applies random sets and removes to an index and to a map, and requires the same
// keys in order and the same places.
func TestIndexMatchesMap(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	keys := newIndex()
	type place struct {
		length  int
		version uint64
	}
	model := map[string]place{}
	// A clone taken on the way must keep the keys that it had.
	var cloned *index
	var clonedKeys []string
	for step := range 20000 {
		if step == 10000 {
			cloned, clonedKeys = keys.clone(), slices.Sorted(maps.Keys(model))
			keys = keys.clone()
		}
		key := fmt.Sprintf("key%03d", random.IntN(400))
		if random.IntN(3) == 0 {
			keys.remove(key)
			delete(model, key)
		} else {
			at := place{random.IntN(1 << 10), uint64(step + 1)}
			keys.set(key, item{logged: make([]byte, at.length), version: at.version})
			model[key] = at
		}
		expected, present := model[key]
		if found, held := keys.find(key); held != present || (held && expected != place{len(found.logged), found.version}) {
			t.Fatalf("step %d: the index holds %v, %v under %s and the model %v, %v", step, found, held, key, expected, present)
		}
	}
	var kept []string
	for currentNode := range cloned.within("", "", false) {
		kept = append(kept, currentNode.key)
	}
	if !slices.Equal(kept, clonedKeys) {
		t.Errorf("the clone lists %d keys and held %d when it was cloned", len(kept), len(clonedKeys))
	}
	var listed []string
	for currentNode := range keys.within("", "", false) {
		listed = append(listed, currentNode.key)
	}
	expected := make([]string, 0, len(model))
	for key := range model {
		expected = append(expected, key)
	}
	slices.Sort(expected)
	if !slices.Equal(listed, expected) {
		t.Errorf("the index lists %d keys and the model holds %d", len(listed), len(expected))
	}
}
