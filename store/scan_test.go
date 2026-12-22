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
		if err := s.Update(func(transaction *Transaction) error {
			transaction.Put([]byte(key), []byte("value of "+key))
			return nil
		}); err != nil {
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
	memory := newMemoryFileSystem(nil)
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
	memory.mutex.Lock()
	data := memory.names["00000000.log"].data
	data[bytes.Index(data, []byte("the value"))] ^= 1
	memory.mutex.Unlock()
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

// resumeKeys are the cursors that the scan tests draw from, held by the store or not.
var resumeKeys = []string{"", "k", "k1", "k15", "k150", "k29", "k3", "z"}

// checkScanAgainstAMap scans a range of the store, reversed or resumed after a random key and limited
// at random, and requires the entries of the model's keys that member selects.
func checkScanAgainstAMap(t *testing.T, s *Store, random *rand.Rand, model map[string]Entry, selected Range, member func(key string) bool) {
	selected.Reverse = random.IntN(2) == 0
	var expected []Entry
	for _, key := range slices.Sorted(maps.Keys(model)) {
		if member(key) {
			expected = append(expected, model[key])
		}
	}
	if selected.Reverse {
		slices.Reverse(expected)
	}
	if random.IntN(2) == 0 {
		selected.Resume, selected.After = true, []byte(resumeKeys[random.IntN(len(resumeKeys))])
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

// TestScanMatchesAMap scans prefixes forward and in reverse, with and without a limit, after random
// commits. Half of the scans resume after a random key, which the store holds or lacks.
func TestScanMatchesAMap(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(3, 3))
	model := map[string]Entry{}
	for range 300 {
		commitRandomly(t, s, random, model)
		drawn := randomPrefix(random, model)
		checkScanAgainstAMap(t, s, random, model, Range{Prefix: drawn.prefix}, func(key string) bool { return strings.HasPrefix(key, string(drawn.prefix)) })
	}
}

// TestReverseScanOfAPrefixThatEndsIn0xff bounds the prefix's keys by the prefix without its last
// bytes of 0xff.
func TestReverseScanOfAPrefixThatEndsIn0xff(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "a\xff", "a\xff\xff", "a\xff\xffz", "b", "\xff", "\xff\xff"} {
		if err := s.Update(func(transaction *Transaction) error { transaction.Put([]byte(key), nil); return nil }); err != nil {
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

// TestRangeScanMatchesAMap scans random ranges, with and without an end, after random commits.
func TestRangeScanMatchesAMap(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(4, 4))
	model := map[string]Entry{}
	bounds := []string{"", "k", "k00", "k01", "k0", "k15", "k150", "k29", "k3", "z", "j"}
	for range 600 {
		commitRandomly(t, s, random, model)
		start, end, hasEnd := bounds[random.IntN(len(bounds))], bounds[random.IntN(len(bounds))], random.IntN(4) > 0
		checkScanAgainstAMap(t, s, random, model, Range{Start: []byte(start), End: []byte(end), HasEnd: hasEnd}, func(key string) bool { return key >= start && (!hasEnd || key < end) })
	}
}

// TestPrefixScanEqualsItsRange scans each prefix of keys with 0xff bytes, and the range from the
// prefix to its end, forward and in reverse, and requires the same entries.
func TestPrefixScanEqualsItsRange(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	// Each prefix is a stored key, and a nil end is a prefix without an end.
	prefixes := []struct{ prefix, end []byte }{
		{[]byte(""), nil}, {[]byte("a"), []byte("b")}, {[]byte("a\xff"), []byte("b")}, {[]byte("a\xff\xff"), []byte("b")},
		{[]byte("a\xff\xffz"), []byte("a\xff\xff{")}, {[]byte("a\x00"), []byte("a\x01")}, {[]byte("b"), []byte("c")},
		{[]byte("\xff"), nil}, {[]byte("\xff\xff"), nil}, {[]byte("\xff\xff\x00"), []byte("\xff\xff\x01")},
	}
	for _, p := range prefixes {
		if err := s.Update(func(transaction *Transaction) error { transaction.Put(p.prefix, p.prefix); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range prefixes {
		if end, bounded := prefixEnd(string(p.prefix)); bounded != (p.end != nil) || end != string(p.end) {
			t.Errorf("the end of the prefix %q is %q, %v", p.prefix, end, bounded)
		}
		for _, reverse := range []bool{false, true} {
			s.View(func(r Reader) error {
				byPrefix, moreByPrefix, _ := r.Scan(Range{Prefix: p.prefix, Reverse: reverse}, false, 100)
				byRange, moreByRange, _ := r.Scan(Range{Start: p.prefix, End: p.end, HasEnd: p.end != nil, Reverse: reverse}, false, 100)
				if moreByPrefix != moreByRange || !reflect.DeepEqual(byPrefix, byRange) {
					t.Errorf("prefix %q, reverse %v: the prefix scan lists %v and the range lists %v", p.prefix, reverse, byPrefix, byRange)
				}
				for _, entry := range byPrefix {
					if !bytes.HasPrefix(entry.Key, p.prefix) {
						t.Errorf("prefix %q lists %q", p.prefix, entry.Key)
					}
				}
				return nil
			})
		}
	}
}

// TestRangeScanOf0xffKeys scans ranges whose bounds and stored keys hold 0xff bytes.
func TestRangeScanOf0xffKeys(t *testing.T) {
	s, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "\xff", "\xff\xff", "\xff\xff\xff", "b"} {
		if err := s.Update(func(transaction *Transaction) error { transaction.Put([]byte(key), nil); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		start, end []byte
		reverse    bool
		expected   string
	}{
		{[]byte("\xff"), nil, false, "\xff \xff\xff \xff\xff\xff "},
		{[]byte("\xff"), nil, true, "\xff\xff\xff \xff\xff \xff "},
		{[]byte("\xff"), []byte("\xff\xff"), false, "\xff "},
		{[]byte("\xff\xff"), []byte("\xff\xff\xff"), true, "\xff\xff "},
		{[]byte(""), []byte("\xff"), true, "b a "},
		{[]byte("\xff\xff\xff\xff"), nil, false, ""},
		{[]byte("b"), []byte("a"), false, ""},
		{[]byte("b"), []byte("a"), true, ""},
		{[]byte("a"), []byte{}, false, ""},
	} {
		s.View(func(r Reader) error {
			entries, more, _ := r.Scan(Range{Start: c.start, End: c.end, HasEnd: c.end != nil, Reverse: c.reverse}, true, 10)
			listed := ""
			for _, entry := range entries {
				listed += string(entry.Key) + " "
			}
			if listed != c.expected || more {
				t.Errorf("the scan of [%q, %q) reverse %v lists %q, more %v", c.start, c.end, c.reverse, listed, more)
			}
			return nil
		})
	}
}
