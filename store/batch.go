package store

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
)

// A Condition holds when the store holds Key at Version, with Absent when it lacks Key, or with OnValue when it holds Key
// with exactly Value. With OnRange it holds when the keys from Key up to End, or to the last key without HasEnd, are as
// they were at Since (see Conditions on a Range in docs/operations.md).
type Condition struct {
	Key     []byte
	Absent  bool
	Version uint64
	OnRange bool
	End     []byte
	HasEnd  bool
	Since   uint64
	OnValue bool
	Value   []byte
}

// Add wraps ErrCounter in each error that the caller's request causes.
var ErrCounter = errors.New("the key holds another value than a counter in range")

// Add adds an amount to the counter under a key and returns the sum. A counter is a value that
// holds a 64-bit integer in decimal, and a key that the store lacks counts as 0.
func (transaction *Transaction) Add(key []byte, amount int64) (sum int64, err error) {
	value, _, found, err := transaction.Get(key)
	if err != nil {
		return 0, err
	}
	if found {
		if sum, err = strconv.ParseInt(string(value), 10, 64); err != nil {
			return 0, fmt.Errorf("the value of %q holds %q: %w", key, value, ErrCounter)
		}
	}
	if amount > 0 && sum > math.MaxInt64-amount || amount < 0 && sum < math.MinInt64-amount {
		return 0, fmt.Errorf("the counter %q at %d overflows with %d added: %w", key, sum, amount, ErrCounter)
	}
	sum += amount
	transaction.Put(key, strconv.AppendInt(nil, sum, 10))
	return sum, nil
}

// Batch runs write when every condition holds in the commit so far, and reports whether it did. An
// error from write removes the changes that write made and leaves the commit's earlier changes.
func (transaction *Transaction) Batch(conditions []Condition, write func() error) (applied bool, err error) {
	scanned := 0
	for _, condition := range conditions {
		if condition.OnRange {
			changed, err := transaction.changedSince(string(condition.Key), string(condition.End), condition.HasEnd, condition.Since, &scanned)
			if err != nil || changed {
				return false, err
			}
			continue
		}
		if condition.OnValue {
			held := false
			if at, changed := transaction.latest[string(condition.Key)]; changed {
				held = !transaction.changes[at].isDelete && bytes.Equal(transaction.changes[at].value, condition.Value)
			} else if candidate, found := transaction.store.find(string(condition.Key)); found && (candidate.isCompressed || len(candidate.logged) == len(condition.Value)) {
				value, err := transaction.store.current().appendValue(nil, string(condition.Key), candidate)
				if err != nil {
					return false, err
				}
				held = bytes.Equal(value, condition.Value)
			}
			if !held {
				return false, nil
			}
			continue
		}
		version, found := transaction.Version(condition.Key)
		if found == condition.Absent || found && version != condition.Version {
			return false, nil
		}
	}
	earlier := len(transaction.changes)
	if err := write(); err != nil {
		transaction.changes = transaction.changes[:earlier]
		clear(transaction.latest)
		transaction.changedKeys = nil
		for at, kept := range transaction.changes {
			transaction.latest[kept.key] = at
		}
		return false, err
	}
	return true, nil
}
