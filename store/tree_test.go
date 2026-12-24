package store

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// TestTreeAgreesWithAMap applies random puts, deletes, and range deletes with checkpoints and reopens to a
// store of small pages, whose keys and values include ones that overflow a page.
func TestTreeAgreesWithAMap(t *testing.T) {
	// Small pages make a few hundred keys a tree of several levels.
	defer func(previous int) { pageBytes = previous }(pageBytes)
	pageBytes = 256
	for seed := range uint64(60) {
		random := rand.New(rand.NewPCG(seed, 1))
		directory := t.TempDir()
		options := Options{CacheBytes: 1 << random.IntN(20), CheckpointBytes: 1 << (9 + random.IntN(12))}
		opened, err := Open(directory, options)
		if err != nil {
			t.Fatal(err)
		}
		model := map[string]string{}
		randomKey := func() string {
			key := fmt.Sprintf("tenant/%d/item/%04d", random.IntN(3), random.IntN(1+int(seed)*20))
			if random.IntN(40) == 0 {
				key += strings.Repeat("long", random.IntN(200))
			}
			return key
		}
		compare := func(when string) {
			keys := slices.Sorted(maps.Keys(model))
			start, end := randomKey(), randomKey()
			for _, reverse := range []bool{false, true} {
				for _, selected := range []Range{{Reverse: reverse}, {Reverse: reverse, Start: []byte(start), End: []byte(end), HasEnd: true}, {Reverse: reverse, Resume: true, After: []byte(start)}} {
					var expected []string
					for _, held := range keys {
						if held >= string(selected.Start) && (!selected.HasEnd || held < string(selected.End)) && (!selected.Resume || !reverse && held > start || reverse && held < start) {
							expected = append(expected, held+"="+model[held])
						}
					}
					if reverse {
						slices.Reverse(expected)
					}
					var found []string
					if err := opened.View(func(reader Reader) error {
						entries, _, err := reader.Scan(selected, false, 1<<30)
						for _, entry := range entries {
							found = append(found, string(entry.Key)+"="+string(entry.Value))
						}
						return err
					}); err != nil {
						t.Fatalf("seed %d, %s: %v", seed, when, err)
					}
					if !slices.Equal(found, expected) {
						t.Fatalf("seed %d, %s, %+v: the store holds %d entries and the model %d", seed, when, selected, len(found), len(expected))
					}
				}
			}
			for range 20 {
				prefix := randomKey()
				prefix = prefix[:random.IntN(len(prefix)+1)]
				length := len(prefix) + random.IntN(6)
				total, byDelimiter, byLength := modelCounts(keys, prefix, length)
				if err := opened.View(func(reader Reader) error {
					if count := reader.Count([]byte(prefix)); count != total {
						t.Fatalf("seed %d, %s: Count(%q) = %d and the model holds %d", seed, when, prefix, count, total)
					}
					if counts := groupCounts(t, reader.CountByDelimiter([]byte(prefix), '/')); !maps.Equal(counts, byDelimiter) {
						t.Fatalf("seed %d, %s: CountByDelimiter(%q) = %v and the model holds %v", seed, when, prefix, counts, byDelimiter)
					}
					if counts := groupCounts(t, reader.CountByLength([]byte(prefix), length)); !maps.Equal(counts, byLength) {
						t.Fatalf("seed %d, %s: CountByLength(%q, %d) = %v and the model holds %v", seed, when, prefix, length, counts, byLength)
					}
					return nil
				}); err != nil {
					t.Fatalf("seed %d, %s: %v", seed, when, err)
				}
				wanted := randomKey()
				if err := opened.View(func(reader Reader) error {
					value, _, found, err := reader.Get([]byte(wanted))
					if held, expected := model[wanted]; err != nil || found != expected || string(value) != held {
						t.Fatalf("seed %d, %s: get(%s) = %d bytes, %v, %v", seed, when, wanted, len(value), found, err)
					}
					return nil
				}); err != nil {
					t.Fatalf("seed %d, %s: %v", seed, when, err)
				}
			}
		}
		for round := range 40 {
			deleting := random.IntN(5) == 0
			err := opened.Update(func(transaction *Transaction) error {
				if random.IntN(12) == 0 {
					start := randomKey()
					const deleteLimit = 300
					transaction.DeleteRange(Range{Start: []byte(start)}, deleteLimit)
					deleted := 0
					for _, held := range slices.Sorted(maps.Keys(model)) {
						if held >= start && deleted < deleteLimit {
							delete(model, held)
							deleted++
						}
					}
				}
				for range random.IntN(80) {
					changed := randomKey()
					if deleting || random.IntN(5) == 0 {
						transaction.Delete([]byte(changed))
						delete(model, changed)
						continue
					}
					value := strings.Repeat("v", random.IntN(40))
					if random.IntN(20) == 0 {
						value = strings.Repeat("big", random.IntN(500))
					}
					transaction.Put([]byte(changed), []byte(value))
					model[changed] = value
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			switch random.IntN(6) {
			case 0:
				err = opened.Checkpoint()
			case 1:
				err = opened.CheckpointIfDue()
			case 2:
				if err = opened.Close(); err == nil {
					opened, err = Open(directory, options)
				}
			}
			if err != nil {
				t.Fatalf("seed %d, round %d: %v", seed, round, err)
			}
			compare(fmt.Sprintf("round %d", round))
		}
		if err := opened.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		summary, err := Verify(directory)
		if err != nil || summary.Keys != len(model) {
			t.Fatalf("seed %d: verify gave %d keys and %v, and the model holds %d", seed, summary.Keys, err, len(model))
		}
		opened.Close()
	}
}

// TestSplitKeepsNodesWithinAPage splits leaves of long keys that share a long prefix, so a node's first key takes
// more bytes than after the key before it.
func TestSplitKeepsNodesWithinAPage(t *testing.T) {
	random := rand.New(rand.NewPCG(6, 6))
	for round := range 2000 {
		var entries []entry
		for i := range 40 {
			length := random.IntN(100)
			value := make([]byte, length)
			entries = append(entries, entry{fmt.Sprintf("%s%02d%s", strings.Repeat("k", 100), i, strings.Repeat("s", 50)), item{logged: value, length: uint32(length)}})
		}
		for _, appending := range []bool{false, true} {
			for _, node := range split(entries, true, appending) {
				if size := len(encodeNode(node)); size > pageDataBytes() && len(node.entries) > 1 {
					t.Fatalf("round %d, appending %v: a node of %d entries takes %d bytes of a page's %d", round, appending, len(node.entries), size, pageDataBytes())
				}
			}
		}
	}
}
