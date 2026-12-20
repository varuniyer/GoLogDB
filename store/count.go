package store

import "strings"

// Count returns the number of keys that start with a prefix. It reads the index alone.
func (r Reader) Count(prefix []byte) (count int) {
	selected := string(prefix)
	for at := r.store.keys.atOrAfter(selected); at != nil && strings.HasPrefix(at.key, selected); at = at.next[0] {
		count++
	}
	return count
}
