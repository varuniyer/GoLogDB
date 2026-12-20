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

// GetIfVersionDiffers returns what Get returns, with a nil value when the key's version equals the
// caller's, so a caller that holds that version's value reads nothing from the log.
func (r Reader) GetIfVersionDiffers(key []byte, version uint64) (value []byte, current uint64, found bool, err error) {
	at, found := r.store.keys.find(string(key))
	if !found {
		return nil, 0, false, nil
	}
	if at.version != version {
		value, err = r.store.value(at)
	}
	return value, at.version, true, err
}
