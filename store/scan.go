package store

// An Entry is a key with its value and its version, the sequence number of its commit at the put.
type Entry struct {
	Key, Value []byte
	Version    uint64
}

// A Range selects the keys that start with Prefix and lie from Start up to but not including End, in key
// order or with Reverse in the opposite order. With Resume it selects the keys that follow After in that
// order. With HasEnd false the range is unbounded above.
type Range struct {
	Prefix     []byte
	Start, End []byte
	HasEnd     bool
	Reverse    bool
	Resume     bool
	After      []byte
}

// bounds returns the first key of the range and, when the range is bounded above, the key that ends it.
func (selected Range) bounds() (start, end string, bounded bool) {
	start = max(string(selected.Start), string(selected.Prefix))
	end, bounded = prefixEnd(string(selected.Prefix))
	if selected.HasEnd && (!bounded || string(selected.End) < end) {
		end, bounded = string(selected.End), true
	}
	return start, end, bounded
}

// Scan returns at most limit entries of a range in its order, and more reports whether the range
// holds a key after them. With keysOnly it leaves each Value nil and reads the changes in memory and the tree alone, so
// it lists a key whose value the disk damaged in a value file, and a Get of that key returns the error.
func (reader Reader) Scan(selected Range, keysOnly bool, limit int) (entries []Entry, more bool, err error) {
	start, end, bounded := selected.bounds()
	if after := string(selected.After); selected.Resume && selected.Reverse && (!bounded || after < end) {
		end, bounded = after, true
	} else if selected.Resume && !selected.Reverse && after >= start {
		start = after + "\x00"
	}
	for key, held := range reader.ascend(start, end, bounded, selected.Reverse) {
		if len(entries) == limit {
			return entries, true, nil
		}
		entry := Entry{Key: []byte(key), Version: held.version}
		if !keysOnly {
			if entry.Value, err = reader.appendValue(nil, key, held); err != nil {
				return nil, false, err
			}
		}
		entries = append(entries, entry)
	}
	return entries, false, nil
}
