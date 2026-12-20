package store

// Exists reports whether the store holds a key. It reads the index alone.
func (r Reader) Exists(key []byte) bool {
	_, found := r.store.keys.find(string(key))
	return found
}
