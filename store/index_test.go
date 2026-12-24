package store

import (
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
)

// listIndex returns what a cursor over a whole index yields, in its order, and the value of each key.
func listIndex(keys *index, reverse bool) (listed []string, held map[string]string) {
	held = map[string]string{}
	for keyCursor := keys.openCursor("", "", false, reverse); keyCursor.peek() != nil; keyCursor.advance() {
		listed = append(listed, keyCursor.peek().key)
		held[keyCursor.peek().key] = string(keyCursor.peek().logged)
	}
	return listed, held
}

// TestIndexMatchesMap sets and removes random keys of an index and a map, and takes clones on the way, which
// later changes must leave alone.
func TestIndexMatchesMap(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	keys, model := newIndex(), map[string]string{}
	var clone *index
	var cloned map[string]string
	for step := range 20000 {
		key := strconv.Itoa(random.IntN(500))
		if step%1000 == 0 {
			clone, cloned, keys = keys, maps.Clone(model), keys.clone()
		}
		if random.IntN(3) == 0 {
			if _, found := keys.find(key); found {
				keys.root = keys.subtreeWithout(keys.root, key)
			}
			delete(model, key)
		} else {
			value := strconv.Itoa(step)
			keys.set(key, item{logged: []byte(value)})
			model[key] = value
		}
		if node, found := keys.find(key); found != (model[key] != "") || found && string(node.logged) != model[key] {
			t.Fatalf("step %d: find(%s) disagrees with the map", step, key)
		}
		if step%997 != 0 && step != 19999 {
			continue
		}
		for _, side := range []struct {
			keys  *index
			model map[string]string
		}{{keys, model}, {clone, cloned}} {
			sorted := slices.Sorted(maps.Keys(side.model))
			forward, held := listIndex(side.keys, false)
			backward, _ := listIndex(side.keys, true)
			slices.Reverse(backward)
			if !slices.Equal(forward, sorted) || !slices.Equal(backward, sorted) || !maps.Equal(held, side.model) || side.keys.count != len(side.model) {
				t.Fatalf("step %d: the index holds %d keys, and the map %d", step, side.keys.count, len(side.model))
			}
		}
	}
	for key := range model {
		keys.root = keys.subtreeWithout(keys.root, key)
	}
	if keys.count != 0 || keys.bytes != 0 {
		t.Fatalf("the emptied index counts %d keys of %d bytes", keys.count, keys.bytes)
	}
}
