package store

import "iter"

// A snapshot is the state of the store's keys that a read reaches. Nothing changes keys while a caller of current's
// kind reads it.
type snapshot struct {
	store    *Store
	keys     *index
	sequence uint64
}

// current returns the store's state. The caller holds writing or reading, or no other goroutine has the store.
func (store *Store) current() snapshot { return snapshot{store, store.keys, store.sequence} }

func (state snapshot) find(key string) (item, bool) {
	if found, ok := state.keys.find(key); ok {
		return found.item, true
	}
	return item{}, false
}

// find returns the item of a key in the store's present state, for a caller of current's kind.
func (store *Store) find(key string) (item, bool) { return store.current().find(key) }

// ascend yields the keys from low up to high, which bounds them only when bounded is set, in key
// order or in reverse.
func (state snapshot) ascend(low, high string, bounded, reverse bool) iter.Seq2[string, item] {
	return func(yield func(string, item) bool) {
		if !reverse {
			for node := range state.keys.within(low, high, bounded) {
				if !yield(node.key, node.item) {
					return
				}
			}
			return
		}
		for keyCursor := state.keys.openCursor(low, high, bounded, true); ; keyCursor.advance() {
			node := keyCursor.peek()
			if node == nil || node.key < low || !yield(node.key, node.item) {
				return
			}
		}
	}
}
