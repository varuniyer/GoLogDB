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
		keys := state.keys
		if !reverse {
			for currentNode := range keys.within(low, high, bounded) {
				if !yield(currentNode.key, currentNode.item) {
					return
				}
			}
			return
		}
		currentNode := keys.head
		if bounded {
			currentNode = keys.nodesBefore(high)[0]
		}
		for level := skipListLevels - 1; level >= 0 && !bounded; level-- {
			for currentNode.next[level] != nil {
				currentNode = currentNode.next[level]
			}
		}
		for ; currentNode != keys.head && currentNode.key >= low; currentNode = currentNode.previous {
			if !yield(currentNode.key, currentNode.item) {
				return
			}
		}
	}
}
