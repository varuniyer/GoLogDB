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
