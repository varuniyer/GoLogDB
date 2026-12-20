package store

import (
	"bytes"
	"fmt"
	"testing"
)

func TestScanReturnsAPrefixInKeyOrder(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"b/2", "a/1", "b/1", "c", "b/3", "b"} {
		if err := s.Update(func(tx *Transaction) error { tx.Put([]byte(key), []byte("value of "+key)); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		prefix   string
		keysOnly bool
		limit    int
		expected string
		more     bool
	}{
		{"b/", false, 10, "b/1=value of b/1@3 b/2=value of b/2@1 b/3=value of b/3@5 ", false},
		{"b", true, 10, "b=@6 b/1=@3 b/2=@1 b/3=@5 ", false},
		{"b/", false, 2, "b/1=value of b/1@3 b/2=value of b/2@1 ", true},
		{"b/", true, 3, "b/1=@3 b/2=@1 b/3=@5 ", false},
		{"", true, 0, "", true},
		{"d", false, 10, "", false},
		{"", true, 10, "a/1=@2 b=@6 b/1=@3 b/2=@1 b/3=@5 c=@4 ", false},
	} {
		s.View(func(r Reader) error {
			entries, more, err := r.Scan(Range{Prefix: []byte(c.prefix)}, c.keysOnly, c.limit)
			listed := ""
			for _, entry := range entries {
				listed += fmt.Sprintf("%s=%s@%d ", entry.Key, entry.Value, entry.Version)
			}
			if err != nil || listed != c.expected || more != c.more {
				t.Errorf("scan(%q, keys only %v, limit %d) = %q, more %v, error %v", c.prefix, c.keysOnly, c.limit, listed, more, err)
			}
			return nil
		})
	}
}

// TestKeysOnlyScanListsAKeyWithADamagedValue flips one bit of a stored value under a running store.
func TestKeysOnlyScanListsAKeyWithADamagedValue(t *testing.T) {
	memory := newMemFS(nil)
	s, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(t *Transaction) error {
		t.Put([]byte("k"), []byte("the value"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	memory.mu.Lock()
	data := memory.names["00000000.log"].data
	data[bytes.Index(data, []byte("the value"))] ^= 1
	memory.mu.Unlock()
	s.View(func(r Reader) error {
		entries, _, err := r.Scan(Range{}, true, 10)
		if err != nil || len(entries) != 1 || string(entries[0].Key) != "k" || entries[0].Version != 1 {
			t.Errorf("the keys-only scan returned %v, %v", entries, err)
		}
		if _, _, err := r.Scan(Range{}, false, 10); err == nil {
			t.Error("the scan with values returned the damaged value without an error")
		}
		return nil
	})
}
