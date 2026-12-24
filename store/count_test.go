package store

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// TestCountMatchesAMap counts random prefixes after random commits.
func TestCountMatchesAMap(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(4, 4))
	model := map[string]Entry{}
	for range 300 {
		commitRandomly(t, store, random, model)
		drawn := randomPrefix(random, model)
		store.View(func(reader Reader) error {
			if count := reader.Count(drawn.prefix); count != len(drawn.entries) {
				t.Fatalf("Count(%q) = %d and the model holds %d", drawn.prefix, count, len(drawn.entries))
			}
			return nil
		})
	}
}

// TestGroupedCountsMatchAMap groups random prefixes' keys by a delimiter and by a length after
// random commits of keys with one to three parts.
func TestGroupedCountsMatchAMap(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(5, 5))
	model := map[string]bool{}
	part := func() string { return []string{"a", "b", "ab", ""}[random.IntN(4)] }
	for range 400 {
		key := strings.Join([]string{part(), part(), part()}[:1+random.IntN(3)], "/")
		model[key] = random.IntN(4) > 0
		if err := store.Update(func(transaction *Transaction) error {
			if model[key] {
				transaction.Put([]byte(key), nil)
			} else {
				transaction.Delete([]byte(key))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		prefix, length := []string{"", "a", "a/", "ab/", "b/a", "/", "c"}[random.IntN(7)], random.IntN(6)
		present := slices.DeleteFunc(slices.Collect(maps.Keys(model)), func(key string) bool { return !model[key] })
		_, byDelimiter, byLength := modelCounts(present, prefix, length)
		store.View(func(reader Reader) error {
			if counts := groupCounts(t, reader.CountByDelimiter([]byte(prefix), '/')); !maps.Equal(counts, byDelimiter) {
				t.Fatalf("CountByDelimiter(%q) = %v and the model holds %v", prefix, counts, byDelimiter)
			}
			if counts := groupCounts(t, reader.CountByLength([]byte(prefix), length)); !maps.Equal(counts, byLength) {
				t.Fatalf("CountByLength(%q, %d) = %v and the model holds %v", prefix, length, counts, byLength)
			}
			return nil
		})
	}
}

// TestCountReadsFewPages counts a tree of many leaves from a cold cache.
func TestCountReadsFewPages(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store := filled(t, memory, 5000)
	defer func() { store.Close() }()
	for _, testCase := range []struct {
		prefix       string
		keys, within int
	}{{"", 5000, 2}, {"key/01", 100, 20}} {
		store.Close()
		var err error
		if store, err = openOn(memory, "d", Options{CheckpointBytes: 1 << 30}); err != nil {
			t.Fatal(err)
		}
		before := memory.counts["readat"]
		store.View(func(reader Reader) error {
			if count := reader.Count([]byte(testCase.prefix)); count != testCase.keys {
				t.Errorf("Count(%q) = %d and the store holds %d", testCase.prefix, count, testCase.keys)
			}
			return nil
		})
		if reads := memory.counts["readat"] - before; reads > testCase.within {
			t.Errorf("Count(%q) read %d pages", testCase.prefix, reads)
		}
	}
}

// TestCommitsGoOnDuringAView commits and checkpoints inside a View, which keeps reading its own state from
// pages that the checkpoints leave alone.
func TestCommitsGoOnDuringAView(t *testing.T) {
	store := filled(t, newMemoryFileSystem(nil), 2000)
	defer store.Close()
	listEntries := func(reader Reader) (listed []string) {
		entries, _, err := reader.Scan(Range{}, false, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			listed = append(listed, string(entry.Key)+"="+string(entry.Value))
		}
		return listed
	}
	if err := store.View(func(reader Reader) error {
		before := listEntries(reader)
		for round := range 6 {
			if err := store.Update(func(transaction *Transaction) error {
				for i := round; i < 2000; i += 3 {
					transaction.Delete(fmt.Appendf(nil, "key/%04d", i))
					transaction.Put(fmt.Appendf(nil, "new/%d/%04d", round, i), []byte("later"))
				}
				return nil
			}); err != nil {
				return err
			}
			if err := store.Checkpoint(); err != nil {
				return err
			}
			if count := reader.Count(nil); count != 2000 || !slices.Equal(listEntries(reader), before) {
				t.Fatalf("round %d changed what the View reads, which counts %d keys", round, count)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// filled returns a checkpointed store of as many keys as named, from key/0000 upward.
func filled(t *testing.T, memory *memoryFileSystem, keys int) *Store {
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		for i := range keys {
			transaction.Put(fmt.Appendf(nil, "key/%04d", i), []byte("value"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	return store
}

// modelCounts counts a model's keys that start with a prefix: all of them, their groups by the delimiter '/', and
// their groups by a length.
func modelCounts(keys []string, prefix string, length int) (total int, byDelimiter, byLength map[string]int) {
	byDelimiter, byLength = map[string]int{}, map[string]int{}
	for _, key := range keys {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		total++
		group, _, delimited := strings.Cut(key[len(prefix):], "/")
		if delimited {
			group += "/"
		}
		byDelimiter[prefix+group]++
		byLength[key[:min(length, len(key))]]++
	}
	return total, byDelimiter, byLength
}

// groupCounts returns the count of each group of a grouped count, whose groups are in key order.
func groupCounts(t *testing.T, groups []PrefixCount) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for i, group := range groups {
		if i > 0 && bytes.Compare(groups[i-1].Key, group.Key) >= 0 {
			t.Fatalf("the group %q follows %q", group.Key, groups[i-1].Key)
		}
		counts[string(group.Key)] = group.Count
	}
	return counts
}
