package store

import (
	"bytes"
	"strings"
	"testing"
)

// TestAppendValueMatchesGet appends a key's value to a prefix and requires the bytes that Get
// returns after it, leaves the prefix alone for an absent key, for a version that the caller holds,
// and for a damaged value, and returns the error of the damaged value.
func TestAppendValueMatchesGet(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	// The value of b lies in a value file, so its damage reaches no other key.
	for key, value := range map[string]string{"a": "the value of a", "b": "the value of b" + strings.Repeat(".", pageBytes), "c": "the value of c", "empty": ""} {
		put(t, store, key, []byte(value))
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	name, offset := fileHolding(t, memory.volatile(), []byte("the value of b."))
	flipBit(memory, name, offset+4)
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
		if extended, _, found, err := reader.AppendValue(prefix, []byte("b")); !bytes.Equal(extended, prefix) || !found || err == nil {
			t.Errorf("AppendValue of the damaged value returned %q, %v, %v", extended, found, err)
		}
		if extended, _, _, err := reader.AppendValueIfVersionDiffers(prefix, []byte("b"), 0); !bytes.Equal(extended, prefix) || err == nil {
			t.Errorf("AppendValueIfVersionDiffers of the damaged value returned %q, %v", extended, err)
		}
		return nil
	})
}
