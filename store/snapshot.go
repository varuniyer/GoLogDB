package store

import "iter"

// A snapshot is one state of the store's keys: the changes that the tree lacks and the tree under them.
// A snapshot's layers stay fixed, and the pages of its tree stay while it is pinned.
// generation is that of the checkpoint that published the tree.
type snapshot struct {
	store         *Store
	pages         *pager
	root          pageLink
	generation    uint64
	delta, frozen *index
	sequence      uint64
}

// current returns the store's state. The caller holds writing or reading, or no other goroutine has the store.
func (store *Store) current() snapshot {
	return snapshot{store, store.pages, store.root.Root, store.root.Generation, store.delta, store.frozen, store.sequence}
}

// layers returns the indexes of the changes that the tree lacks, the newer first.
func (state snapshot) layers() []*index {
	if state.frozen == nil {
		return []*index{state.delta}
	}
	return []*index{state.delta, state.frozen}
}

// find returns the item of a key from the newest layer that holds it.
func (state snapshot) find(key string) (item, bool) {
	for _, layer := range state.layers() {
		if found, ok := layer.find(key); ok {
			return found.item, !found.isDeleted
		}
	}
	return state.pages.find(state.root, key)
}

// find returns the item of a key in the store's current state. The caller holds what current requires.
func (store *Store) find(key string) (item, bool) { return store.current().find(key) }

// ascend yields the keys from low up to high, which bounds them only when bounded is set, in key
// order or in reverse. It reads the layers together with the tree, where a newer layer's key hides an older one.
func (state snapshot) ascend(low, high string, bounded, reverse bool) iter.Seq2[string, item] {
	return func(yield func(string, item) bool) {
		var cursors []*cursor
		for _, layer := range state.layers() {
			cursors = append(cursors, layer.openCursor(low, high, bounded, reverse))
		}
		before := func(first, second string) bool { return first != second && first < second != reverse }
		// drain yields the layers' keys up to limit, or all of them without one. It reports whether a
		// layer held limit itself, and whether the caller takes more.
		drain := func(limit *string) (hidden, more bool) {
			for {
				var next *indexNode
				for _, keyCursor := range cursors {
					node := keyCursor.peek()
					if node != nil && (reverse && node.key >= low || !reverse && (!bounded || node.key < high)) && (next == nil || before(node.key, next.key)) {
						next = node
					}
				}
				if next == nil || limit != nil && before(*limit, next.key) {
					return false, true
				}
				for _, keyCursor := range cursors {
					if node := keyCursor.peek(); node != nil && node.key == next.key {
						keyCursor.advance()
					}
				}
				if !next.isDeleted && !yield(next.key, next.item) {
					return false, false
				}
				if limit != nil && next.key == *limit {
					return true, true
				}
			}
		}
		if state.pages.walk(state.root, low, high, bounded, reverse, func(held *entry) bool {
			hidden, more := drain(&held.key)
			return more && (hidden || yield(held.key, held.item))
		}) {
			drain(nil)
		}
	}
}
