package store

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

// TestLeaseMatchesAMap has three owners ask for four leases while a clock advances, and follows
// each lease's owner and expiry in a map.
func TestLeaseMatchesAMap(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	type lease struct {
		owner  string
		expiry time.Time
	}
	random := rand.New(rand.NewPCG(7, 7))
	model := map[string]lease{}
	now := time.Unix(1_800_000_000, 0)
	taken, refused := 0, 0
	for range 2000 {
		now = now.Add(time.Duration(random.IntN(40)) * time.Millisecond)
		key, owner := fmt.Sprint("lease", random.IntN(4)), fmt.Sprint("owner", random.IntN(3))
		duration := time.Duration(random.IntN(200)) * time.Millisecond
		expected, held := model[key]
		expectedTaken := !held || expected.owner == owner || !expected.expiry.After(now)
		if expectedTaken {
			expected = lease{owner, now.Add(duration)}
			model[key] = expected
			taken++
		} else {
			refused++
		}
		if err := store.Update(func(transaction *Transaction) error {
			expiry, isTaken, err := transaction.Lease([]byte(key), []byte(owner), duration, now)
			if err != nil || isTaken != expectedTaken || !expiry.Equal(expected.expiry) {
				t.Fatalf("Lease(%s, %s, %v) at %v = %v, %v, %v and the model holds %+v", key, owner, duration, now, expiry, isTaken, err, expected)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("The owners took or renewed a lease %d times, and the store refused them %d times.", taken, refused)
}

func TestLeaseReturnsAnErrorForAValueWithoutAnExpiry(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	store.Update(func(transaction *Transaction) error {
		transaction.Put([]byte("k"), []byte("short"))
		if _, taken, err := transaction.Lease([]byte("k"), []byte("owner"), time.Second, time.Unix(1, 0)); !errors.Is(err, ErrLease) || taken {
			t.Errorf("a lease on a value of 5 bytes returned %v, %v", taken, err)
		}
		return nil
	})
}
