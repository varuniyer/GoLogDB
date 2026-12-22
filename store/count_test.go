package store

import (
	"bytes"
	"maps"
	"math/rand/v2"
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
		byDelimiter, byLength := map[string]int{}, map[string]int{}
		for key, held := range model {
			if held && strings.HasPrefix(key, prefix) {
				group, _, delimited := strings.Cut(key[len(prefix):], "/")
				if delimited {
					group += "/"
				}
				byDelimiter[prefix+group]++
				byLength[key[:min(length, len(key))]]++
			}
		}
		listed := func(groups []PrefixCount) map[string]int {
			counts := map[string]int{}
			for i, group := range groups {
				if i > 0 && bytes.Compare(groups[i-1].Key, group.Key) >= 0 {
					t.Fatalf("the group %q follows %q", group.Key, groups[i-1].Key)
				}
				counts[string(group.Key)] = group.Count
			}
			return counts
		}
		store.View(func(reader Reader) error {
			if counts := listed(reader.CountByDelimiter([]byte(prefix), '/')); !maps.Equal(counts, byDelimiter) {
				t.Fatalf("CountByDelimiter(%q) = %v and the model holds %v", prefix, counts, byDelimiter)
			}
			if counts := listed(reader.CountByLength([]byte(prefix), length)); !maps.Equal(counts, byLength) {
				t.Fatalf("CountByLength(%q, %d) = %v and the model holds %v", prefix, length, counts, byLength)
			}
			return nil
		})
	}
}
