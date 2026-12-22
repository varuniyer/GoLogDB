package store

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestIndexMatchesMap applies random sets and removes to an index and to a map, and requires the same
// keys in order, the same places, and as live bytes the size of a record's payload that puts each key.
func TestIndexMatchesMap(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	keys := newIndex()
	type place struct {
		offset  int64
		length  uint32
		version uint64
	}
	model := map[string]place{}
	for step := range 20000 {
		key := fmt.Sprintf("key%03d", random.IntN(400))
		if random.IntN(3) == 0 {
			keys.remove(key)
			delete(model, key)
		} else {
			at := place{random.Int64N(1 << 40), random.Uint32N(1 << 10), uint64(step + 1)}
			keys.set(key, at.offset, at.length, at.version, false)
			model[key] = at
		}
		expected, present := model[key]
		if found, held := keys.find(key); held != present || (held && expected != place{found.offset, found.length, found.version}) {
			t.Fatalf("step %d: the index holds %v, %v under %s and the model %v, %v", step, found, held, key, expected, present)
		}
	}
	var listed []string
	live := int64(0)
	for currentNode := keys.head.next[0]; currentNode != nil; currentNode = currentNode.next[0] {
		listed = append(listed, currentNode.key)
		encoded, _ := encodeRecord(0, []change{{key: currentNode.key, value: make([]byte, currentNode.length)}}, 0)
		live += int64(len(encoded) - headerBytes - 8)
	}
	expected := make([]string, 0, len(model))
	for key := range model {
		expected = append(expected, key)
	}
	slices.Sort(expected)
	if !slices.Equal(listed, expected) {
		t.Errorf("the index lists %d keys and the model holds %d", len(listed), len(expected))
	}
	if keys.liveBytes != live {
		t.Errorf("the index counts %d live bytes and its nodes hold %d", keys.liveBytes, live)
	}
}
