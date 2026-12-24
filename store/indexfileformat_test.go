package store

import "testing"

// TestSortedIndexBuilderRefusesKeysOutOfOrder requires add to refuse a key that equals or sorts before the last one.
func TestSortedIndexBuilderRefusesKeysOutOfOrder(t *testing.T) {
	keys := newIndex()
	build := newSortedIndexBuilder(&keys)
	for _, key := range []string{"b", "c"} {
		if !build.add(key, 12, 1, 1, false) {
			t.Fatalf("add refused %q", key)
		}
	}
	for _, key := range []string{"c", "a", "b"} {
		if build.add(key, 12, 1, 1, false) {
			t.Errorf("add accepted %q after c", key)
		}
	}
	if keys.count != 2 || keys.liveBytes != 2*putBytes("b", 1) {
		t.Errorf("the index holds %d keys and %d live bytes", keys.count, keys.liveBytes)
	}
}
