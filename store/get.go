package store

// Exists reports whether the store holds a key. It reads the changes in memory and the tree alone.
func (reader Reader) Exists(key []byte) bool {
	_, found := reader.find(string(key))
	return found
}

// MultiGet returns the entry of each key that the store holds, in the order of keys, and the keys
// that it lacks.
func (reader Reader) MultiGet(keys [][]byte) (entries []Entry, missing [][]byte, err error) {
	for _, key := range keys {
		value, version, found, err := reader.Get(key)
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

// AppendValue appends the value of a key to destination and returns the key's version. The bytes that it
// appends are the bytes that Get returns. A failed read or a damaged value returns the error and destination
// as it was.
func (reader Reader) AppendValue(destination, key []byte) (extended []byte, version uint64, found bool, err error) {
	name := string(key)
	held, found := reader.find(name)
	if !found {
		return destination, 0, false, nil
	}
	extended, err = reader.appendValue(destination, name, held)
	return extended, held.version, true, err
}

// AppendValueIfVersionDiffers does what AppendValue does, except that it returns destination unchanged when
// the key's version equals the caller's, so a caller that holds that version's value pays for the lookup alone.
func (reader Reader) AppendValueIfVersionDiffers(destination, key []byte, version uint64) (extended []byte, current uint64, found bool, err error) {
	name := string(key)
	held, found := reader.find(name)
	if !found {
		return destination, 0, false, nil
	}
	if held.version == version {
		return destination, held.version, true, nil
	}
	extended, err = reader.appendValue(destination, name, held)
	return extended, held.version, true, err
}
