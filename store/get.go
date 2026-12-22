package store

// Exists reports whether the store holds a key. It reads the index alone.
func (r Reader) Exists(key []byte) bool {
	_, found := r.store.keys.find(string(key))
	return found
}

// MultiGet returns the entry of each key that the store holds, in the order of keys, and the keys
// that it lacks.
func (r Reader) MultiGet(keys [][]byte) (entries []Entry, missing [][]byte, err error) {
	for _, key := range keys {
		value, version, found, err := r.Get(key)
		if err != nil {
			return nil, nil, err
		}
		if found {
			entries = append(entries, Entry{Key: key, Value: value, Version: version})
		} else {
			missing = append(missing, key)
		}
	}
	return entries, missing, nil
}

// AppendValue appends the value of a key to dst and returns the key's version. The bytes that it
// appends are the bytes that Get returns. A failed read or a damaged value returns the error and dst
// as it was.
func (r Reader) AppendValue(dst, key []byte) (extended []byte, version uint64, found bool, err error) {
	currentNode, found := r.store.keys.find(string(key))
	if !found {
		return dst, 0, false, nil
	}
	extended, err = r.store.appendValue(dst, currentNode)
	return extended, currentNode.version, true, err
}

// AppendValueIfVersionDiffers does what AppendValue does, except that it returns dst unchanged when
// the key's version equals the caller's, so a caller that holds that version's value reads only the
// version from the index.
func (r Reader) AppendValueIfVersionDiffers(dst, key []byte, version uint64) (extended []byte, current uint64, found bool, err error) {
	currentNode, found := r.store.keys.find(string(key))
	if !found {
		return dst, 0, false, nil
	}
	if currentNode.version == version {
		return dst, currentNode.version, true, nil
	}
	extended, err = r.store.appendValue(dst, currentNode)
	return extended, currentNode.version, true, err
}
