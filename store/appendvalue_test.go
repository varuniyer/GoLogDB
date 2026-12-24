package store

import (
	"bytes"
	"testing"
)

// TestAppendValueMatchesGet appends a key's value to a prefix and requires the bytes that Get
// returns after it, and leaves the prefix alone for an absent key and for a version that the caller holds.
func TestAppendValueMatchesGet(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if err := commitStep(store, step{changes: []change{{key: key, value: []byte("the value of " + key)}}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := commitStep(store, step{changes: []change{{key: "empty", value: []byte{}}}}); err != nil {
		t.Fatal(err)
	}
	store.View(func(reader Reader) error {
		prefix := []byte("prefix")
		for _, key := range []string{"a", "c", "empty"} {
			value, version, _, _ := reader.Get([]byte(key))
			extended, appendedVersion, found, err := reader.AppendValue(append(make([]byte, 0, 2), prefix...), []byte(key))
			if err != nil || !found || appendedVersion != version || !bytes.Equal(extended, append(append([]byte{}, prefix...), value...)) {
				t.Errorf("AppendValue of %s returned %q, %d, %v, %v and Get returned %q at %d", key, extended, appendedVersion, found, err, value, version)
			}
		}
		_, version, _, _ := reader.Get([]byte("a"))
		if extended, current, found, err := reader.AppendValueIfVersionDiffers(prefix, []byte("a"), version); !bytes.Equal(extended, prefix) || current != version || !found || err != nil {
			t.Errorf("AppendValueIfVersionDiffers under the held version returned %q, %d, %v, %v", extended, current, found, err)
		}
		if extended, _, found, err := reader.AppendValueIfVersionDiffers(prefix, []byte("a"), version+1); !bytes.Equal(extended, append([]byte("prefix"), "the value of a"...)) || !found || err != nil {
			t.Errorf("AppendValueIfVersionDiffers under another version returned %q, %v, %v", extended, found, err)
		}
		if extended, _, found, err := reader.AppendValue(prefix, []byte("missing")); !bytes.Equal(extended, prefix) || found || err != nil {
			t.Errorf("AppendValue of a missing key returned %q, %v, %v", extended, found, err)
		}
		return nil
	})
}
