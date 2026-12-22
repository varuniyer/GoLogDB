package store

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestDeleteRangeMatchesAMap runs commits of random puts, deletes, and range deletes, and applies each
// to a map. A range delete follows the commit's earlier puts and deletes, and every commit's result is
// checked against the map, also after a reopen.
func TestDeleteRangeMatchesAMap(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(5, 5))
	model := map[string]string{}
	bounds := []string{"", "k", "k00", "k01", "k0", "k15", "k29", "k3", "z", "j"}
	deletedInTotal := 0
	for commit := range 400 {
		err := store.Update(func(transaction *Transaction) error {
			for range 1 + random.IntN(8) {
				key := fmt.Sprintf("k%02d", random.IntN(30))
				switch random.IntN(5) {
				case 0:
					transaction.Delete([]byte(key))
					delete(model, key)
				case 1, 2:
					transaction.Put([]byte(key), []byte(key))
					model[key] = key
				default:
					start, end, hasEnd, limit := bounds[random.IntN(len(bounds))], bounds[random.IntN(len(bounds))], random.IntN(4) > 0, random.IntN(12)
					var inRange []string
					for _, held := range slices.Sorted(maps.Keys(model)) {
						if held >= start && (!hasEnd || held < end) {
							inRange = append(inRange, held)
						}
					}
					expectedDeleted := min(limit, len(inRange))
					deleted, last, more := transaction.DeleteRange(Range{Start: []byte(start), End: []byte(end), HasEnd: hasEnd}, limit)
					if deleted != expectedDeleted || more != (len(inRange) > limit) || deleted > 0 && string(last) != inRange[deleted-1] || deleted == 0 && last != nil {
						t.Fatalf("commit %d: DeleteRange(%q, %q, %v, limit %d) = %d, %v and the model holds %q", commit, start, end, hasEnd, limit, deleted, more, inRange)
					}
					for _, key := range inRange[:expectedDeleted] {
						delete(model, key)
					}
					deletedInTotal += deleted
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if commit%50 == 49 {
			store.Close()
			if store, err = openOn(memory, "d"); err != nil {
				t.Fatal(err)
			}
		}
		if found, err := contents(store); err != nil || !maps.Equal(found, model) {
			t.Fatalf("after commit %d the store holds %s and the model %s (%v)", commit, short(found), short(model), err)
		}
	}
	if deletedInTotal == 0 {
		t.Fatal("no range delete removed a key")
	}
}

// TestDeleteRangeSeesTheCommitsEarlierChanges puts keys into a range before the range delete in one
// commit, and deletes one key of the range before it. The put keys go, and the deleted key leaves the count.
func TestDeleteRangeSeesTheCommitsEarlierChanges(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		for _, key := range []string{"a", "b", "c"} {
			transaction.Put([]byte(key), nil)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		transaction.Put([]byte("b0"), nil)
		transaction.Put([]byte("d"), nil)
		transaction.Delete([]byte("b"))
		deleted, _, more := transaction.DeleteRange(Range{Start: []byte("a"), End: []byte("d"), HasEnd: true}, 100)
		if deleted != 3 || more {
			t.Errorf("the range delete counts %d, more %v, and the range held a, b0, and c", deleted, more)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if found, _ := contents(store); !maps.Equal(found, map[string]string{"d": ""}) {
		t.Fatalf("the store holds %s", short(found))
	}
}

// TestDeleteRangeLimitAndResume deletes 25 keys in calls of at most 10 that each start after the
// last deleted key, and requires the counts 10, 10, and 5 with more on the first two.
func TestDeleteRangeLimitAndResume(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		for i := range 30 {
			transaction.Put(fmt.Appendf(nil, "k%02d", i), nil)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	start := []byte("k00")
	for call, expected := range []struct {
		deleted int
		more    bool
	}{{10, true}, {10, true}, {5, false}} {
		var deleted int
		var last []byte
		var more bool
		if err := store.Update(func(transaction *Transaction) error {
			deleted, last, more = transaction.DeleteRange(Range{Start: start, End: []byte("k25"), HasEnd: true}, 10)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if deleted != expected.deleted || more != expected.more {
			t.Fatalf("a call from %q deleted %d with more %v, and the test expects %d and %v", start, deleted, more, expected.deleted, expected.more)
		}
		if want := fmt.Sprintf("k%02d", 10*(call+1)-1); call < 2 && string(last) != want {
			t.Fatalf("the call deleted through %q, and the test expects %q", last, want)
		}
		start = append(last, 0)
	}
	if found, _ := contents(store); len(found) != 5 {
		t.Fatalf("the store holds %s", short(found))
	}
}

// TestDeleteRangeInABatchThatFails deletes a range inside a batch whose write returns an error, and
// requires that the keys stay and that a range delete before the batch stays.
func TestDeleteRangeInABatchThatFails(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		for _, key := range []string{"a", "b", "c"} {
			transaction.Put([]byte(key), nil)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("the write fails")
	if err := store.Update(func(transaction *Transaction) error {
		transaction.DeleteRange(Range{Start: []byte("a"), End: []byte("b"), HasEnd: true}, 10)
		applied, err := transaction.Batch(nil, func() error {
			transaction.DeleteRange(Range{Start: []byte("b"), End: []byte("d"), HasEnd: true}, 10)
			return failure
		})
		if applied || err != failure {
			t.Errorf("the batch returned %v, %v", applied, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if found, _ := contents(store); !maps.Equal(found, map[string]string{"b": "", "c": ""}) {
		t.Fatalf("the store holds %s", short(found))
	}
}

// TestDeleteRangeRemovesLeasesAndRaisesVersions deletes a held lease, which the next owner then takes,
// and puts a deleted key again at a version above its earlier one.
func TestDeleteRangeRemovesLeasesAndRaisesVersions(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	if err := store.Update(func(transaction *Transaction) error {
		if _, taken, err := transaction.Lease([]byte("lease"), []byte("first"), time.Hour, now); err != nil || !taken {
			t.Fatalf("the first lease returned %v, %v", taken, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var earlier uint64
	store.View(func(reader Reader) error { _, earlier, _, _ = reader.Get([]byte("lease")); return nil })
	if err := store.Update(func(transaction *Transaction) error {
		if deleted, _, _ := transaction.DeleteRange(Range{Prefix: []byte("lease")}, 10); deleted != 1 {
			t.Errorf("the range delete counts %d keys", deleted)
		}
		if _, taken, err := transaction.Lease([]byte("lease"), []byte("second"), time.Hour, now); err != nil || !taken {
			t.Errorf("the lease after the range delete returned %v, %v", taken, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	store.View(func(reader Reader) error {
		if _, later, found, _ := reader.Get([]byte("lease")); !found || later <= earlier {
			t.Errorf("the lease key holds the version %d after %d", later, earlier)
		}
		return nil
	})
}

// TestDeleteRangeHoldsToItsPrefix deletes the range of a prefix of 0xff bytes and the keys
// outside it stay.
func TestDeleteRangeHoldsToItsPrefix(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(transaction *Transaction) error {
		for _, key := range []string{"a", "\xff", "\xff\xff", "\xfe\xff", "b"} {
			transaction.Put([]byte(key), nil)
		}
		deleted, _, more := transaction.DeleteRange(Range{Prefix: []byte("\xff")}, 10)
		if deleted != 2 || more {
			t.Errorf("the range delete counts %d, more %v", deleted, more)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	found, _ := contents(store)
	if names := strings.Join(slices.Sorted(maps.Keys(found)), "|"); names != "a|b|\xfe\xff" {
		t.Fatalf("the store holds %q", names)
	}
}
