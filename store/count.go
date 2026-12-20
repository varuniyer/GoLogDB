package store

import (
	"iter"
	"strings"
)

// withPrefix yields the nodes whose keys start with a prefix, in key order.
func (x *index) withPrefix(prefix string) iter.Seq[*node] {
	return func(yield func(*node) bool) {
		for at := x.atOrAfter(prefix); at != nil && strings.HasPrefix(at.key, prefix) && yield(at); at = at.next[0] {
		}
	}
}

// Count returns the number of keys that start with a prefix. It reads the index alone.
func (r Reader) Count(prefix []byte) (count int) {
	for range r.store.keys.withPrefix(string(prefix)) {
		count++
	}
	return count
}

// A Group is the number of keys that start with Key.
type Group struct {
	Key   []byte
	Count int
}

// countGroups counts the keys that start with a prefix under the group that groupOf gives each. A
// group is a prefix of its keys, so the keys of one group are adjacent in key order.
func (r Reader) countGroups(prefix []byte, groupOf func(key string) string) (groups []Group) {
	for at := range r.store.keys.withPrefix(string(prefix)) {
		if group := groupOf(at.key); len(groups) == 0 || string(groups[len(groups)-1].Key) != group {
			groups = append(groups, Group{Key: []byte(group)})
		}
		groups[len(groups)-1].Count++
	}
	return groups
}

// CountByDelimiter counts the keys that start with a prefix in groups, in key order. A key's group
// is the key through the first delimiter after the prefix, or the whole key without one.
func (r Reader) CountByDelimiter(prefix []byte, delimiter byte) []Group {
	return r.countGroups(prefix, func(key string) string {
		if at := strings.IndexByte(key[len(prefix):], delimiter); at >= 0 {
			return key[:len(prefix)+at+1]
		}
		return key
	})
}

// CountByLength counts the keys that start with a prefix in groups, in key order. A key's group is
// its first length bytes, or the whole of a shorter key.
func (r Reader) CountByLength(prefix []byte, length int) []Group {
	return r.countGroups(prefix, func(key string) string { return key[:min(length, len(key))] })
}
