package store

import "strings"

// An Entry is a key with its value and its version, the sequence number of the commit that put it.
type Entry struct {
	Key, Value []byte
	Version    uint64
}

// A Range selects the keys that start with Prefix, in key order or with Reverse from the last key
// to the first.
type Range struct {
	Prefix  []byte
	Reverse bool
}

// Scan returns at most limit entries of a range in its order, and more reports whether the range
// holds a key after them. With keysOnly it leaves each Value nil and reads the index alone, so it
// lists a key whose value the disk damaged, and a Get of that key returns the error.
func (r Reader) Scan(selected Range, keysOnly bool, limit int) (entries []Entry, more bool, err error) {
	keys, prefix := &r.store.keys, string(selected.Prefix)
	at, following := keys.before(prefix)[0].next[0], func(n *node) *node { return n.next[0] }
	if selected.Reverse {
		at, following = keys.lastWithPrefix(prefix), func(n *node) *node { return n.previous }
	}
	for ; at != nil && at != keys.head && strings.HasPrefix(at.key, prefix); at = following(at) {
		if len(entries) == limit {
			return entries, true, nil
		}
		entry := Entry{Key: []byte(at.key), Version: at.version}
		if !keysOnly {
			if entry.Value, err = r.store.value(at); err != nil {
				return nil, false, err
			}
		}
		entries = append(entries, entry)
	}
	return entries, false, nil
}
