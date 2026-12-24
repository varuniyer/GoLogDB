package store

import (
	"maps"
	"slices"
	"strings"
)

// A PrefixCount is the number of keys that start with Key.
type PrefixCount struct {
	Key   []byte
	Count int
}

// A grouping gives the group of a key. byPrefix reports that every key with that
// prefix is in the group. Otherwise the group holds the key alone or with keys that the grouping must see.
type grouping func(key string) (group string, byPrefix bool)

// Count returns the number of keys that start with a prefix.
func (reader Reader) Count(prefix []byte) (count int) {
	for _, group := range reader.countByPrefix(string(prefix), func(string) (string, bool) { return string(prefix), true }) {
		count += group.Count
	}
	return count
}

// CountByDelimiter counts the keys that start with a prefix in groups, in key order. A key's group
// is the key through the first delimiter after the prefix, or the whole key without one.
func (reader Reader) CountByDelimiter(prefix []byte, delimiter byte) []PrefixCount {
	return reader.countByPrefix(string(prefix), func(key string) (string, bool) {
		if at := strings.IndexByte(key[len(prefix):], delimiter); at >= 0 {
			return key[:len(prefix)+at+1], true
		}
		return key, false
	})
}

// CountByLength counts the keys that start with a prefix in groups, in key order. A key's group is
// its first length bytes, or the whole of a shorter key.
func (reader Reader) CountByLength(prefix []byte, length int) []PrefixCount {
	return reader.countByPrefix(string(prefix), func(key string) (string, bool) {
		return key[:min(length, len(key))], len(key) >= length
	})
}

// countByPrefix counts the keys that start with a prefix under the group that groupOf gives each. A
// group is a prefix of its keys, so the keys of one group are adjacent in key order.
func (reader Reader) countByPrefix(prefix string, groupOf grouping) (groups []PrefixCount) {
	end, bounded := prefixEnd(prefix)
	reader.pages.count(reader.root, keyBounds{high: end, bounded: bounded, low: prefix}, keyBounds{}, groupOf, func(group string, keys int) {
		if len(groups) == 0 || string(groups[len(groups)-1].Key) != group {
			groups = append(groups, PrefixCount{Key: []byte(group)})
		}
		groups[len(groups)-1].Count += keys
	})
	changed := map[string]int{}
	layers := reader.layers()
	for depth, layer := range layers {
		under := snapshot{pages: reader.pages, root: reader.root, delta: newIndex()}
		if depth+1 < len(layers) {
			under.delta = layers[depth+1]
		}
		for node := range layer.within(prefix, end, bounded) {
			// The answer stays for the layer's life, because a checkpoint moves changes into the tree and keeps the set of keys.
			held, known := layer.inBelow.Load(node.key)
			if !known {
				_, held = under.find(node.key)
				layer.inBelow.Store(node.key, held)
			}
			if present := !node.isDeleted; present != held.(bool) {
				group, _ := groupOf(node.key)
				if present {
					changed[group]++
				} else {
					changed[group]--
				}
			}
		}
	}
	if len(changed) == 0 {
		return groups
	}
	var merged []PrefixCount
	added := func(group string, keys int) {
		if keys != 0 {
			merged = append(merged, PrefixCount{Key: []byte(group), Count: keys})
		}
	}
	pending := slices.Sorted(maps.Keys(changed))
	for _, held := range groups {
		for len(pending) > 0 && pending[0] < string(held.Key) {
			added(pending[0], changed[pending[0]])
			pending = pending[1:]
		}
		if len(pending) > 0 && pending[0] == string(held.Key) {
			held.Count += changed[pending[0]]
			pending = pending[1:]
		}
		added(string(held.Key), held.Count)
	}
	for _, group := range pending {
		added(group, changed[group])
	}
	return merged
}

// A keyBounds is the keys from low up to high, which bounds them only when bounded is set.
type keyBounds struct {
	low, high string
	bounded   bool
}

// count passes to add the number of keys of the subtree under link that selected holds, under their groups
// in key order. subtree is the range that the parents' keys give this subtree, which holds all its keys.
func (pages *pager) count(link pageLink, selected, subtree keyBounds, groupOf grouping, add func(string, int)) {
	if !link.Present {
		return
	}
	node := pages.node(link.Number)
	if node.leaf {
		end := len(node.entries)
		if selected.bounded {
			end = node.search(selected.high)
		}
		for _, held := range node.entries[node.search(selected.low):end] {
			group, _ := groupOf(held.key)
			add(group, 1)
		}
		return
	}
	for i, held := range node.entries {
		under := subtree
		if i > 0 {
			under.low = held.key
		}
		if i+1 < len(node.entries) {
			under.high, under.bounded = node.entries[i+1].key, true
		}
		if selected.bounded && under.low >= selected.high {
			return
		}
		if under.bounded && under.high <= selected.low {
			continue
		}
		if under.low >= selected.low && (!selected.bounded || under.bounded && under.high <= selected.high) {
			if group, byPrefix := groupOf(under.low); byPrefix {
				if end, bounded := prefixEnd(group); !bounded || under.bounded && under.high <= end {
					add(group, int(held.keys))
					continue
				}
			}
		}
		pages.count(pageLink{held.page, true}, selected, under, groupOf, add)
	}
}
