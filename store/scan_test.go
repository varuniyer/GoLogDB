package store

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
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

// A prefixed holds a prefix and the model's entries whose keys start with it, in key order.
type prefixed struct {
	prefix  []byte
	entries []Entry
}

func randomPrefix(random *rand.Rand, model map[string]Entry) (drawn prefixed) {
	drawn.prefix = []byte([]string{"", "k", "k0", "k1", "k2", "k29", "k3", "j", "l"}[random.IntN(9)])
	for _, key := range slices.Sorted(maps.Keys(model)) {
		if strings.HasPrefix(key, string(drawn.prefix)) {
			drawn.entries = append(drawn.entries, model[key])
		}
	}
	return drawn
}

// TestScanMatchesAMap scans prefixes forward and in reverse, with and without a limit, after random
// commits. Half of the scans resume after a random key, which the store holds or lacks.
func TestScanMatchesAMap(t *testing.T) {
	s, err := openOn(newMemFS(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(3, 3))
	model := map[string]Entry{}
	for range 300 {
		commitRandomly(t, s, random, model)
		drawn := randomPrefix(random, model)
		selected, expected := Range{Prefix: drawn.prefix, Reverse: random.IntN(2) == 0}, drawn.entries
		if selected.Reverse {
			slices.Reverse(expected)
		}
		if random.IntN(2) == 0 {
			selected.Resume, selected.After = true, []byte([]string{"", "k", "k1", "k15", "k150", "k29", "k3", "z"}[random.IntN(8)])
			expected = slices.DeleteFunc(expected, func(entry Entry) bool {
				return bytes.Compare(entry.Key, selected.After) != map[bool]int{false: 1, true: -1}[selected.Reverse]
			})
		}
		limit := random.IntN(12)
		expectedMore := len(expected) > limit
		expected = expected[:min(limit, len(expected))]
		s.View(func(r Reader) error {
			entries, more, err := r.Scan(selected, false, limit)
			if err != nil || more != expectedMore || !slices.EqualFunc(entries, expected, func(a, b Entry) bool { return reflect.DeepEqual(a, b) }) {
				t.Fatalf("Scan(%+v, limit %d) = %v, %v, %v and the model holds %v", selected, limit, entries, more, err, expected)
			}
			return nil
		})
	}
}

// TestReverseScanOfAPrefixThatEndsIn0xff bounds the prefix's keys by the prefix without its last
// bytes of 0xff.
func TestReverseScanOfAPrefixThatEndsIn0xff(t *testing.T) {
	s, err := openOn(newMemFS(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "a\xff", "a\xff\xff", "a\xff\xffz", "b", "\xff", "\xff\xff"} {
		if err := s.Update(func(tx *Transaction) error { tx.Put([]byte(key), nil); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for prefix, expected := range map[string]string{"a\xff": "a\xff\xffz a\xff\xff a\xff ", "\xff": "\xff\xff \xff ", "a\xff\xff": "a\xff\xffz a\xff\xff ", "": "\xff\xff \xff b a\xff\xffz a\xff\xff a\xff a "} {
		s.View(func(r Reader) error {
			entries, _, _ := r.Scan(Range{Prefix: []byte(prefix), Reverse: true}, true, 10)
			listed := ""
			for _, entry := range entries {
				listed += string(entry.Key) + " "
			}
			if listed != expected {
				t.Errorf("the reverse scan of %q lists %q", prefix, listed)
			}
			return nil
		})
	}
}
