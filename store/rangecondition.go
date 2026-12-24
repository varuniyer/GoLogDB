package store

import "errors"

// maxScannedKeys is the number of keys that the range conditions of one Batch scan before it gives up. A test lowers it.
var maxScannedKeys = 1_000_000

var (
	// ErrFutureSequence wraps the error of a range condition whose sequence number lies after the store's last commit.
	ErrFutureSequence = errors.New("a range condition names a sequence number that lies after the store's last commit")
	// ErrScanLimit wraps the error of a Batch whose range conditions scan more keys than maxScannedKeys.
	ErrScanLimit = errors.New("the range conditions scan more keys than the limit")
)

// changedSince reports whether a key in [start, end) was put or deleted after a sequence number, in the
// stored state or in the commit so far. It adds the keys that it visits to scanned.
func (transaction *Transaction) changedSince(start, end string, bounded bool, since uint64, scanned *int) (bool, error) {
	if since > transaction.store.sequence {
		return false, ErrFutureSequence
	}
	if since < transaction.store.deleted.minimum {
		return true, nil
	}
	// examine reports a change after since, and counts a key against the scan's allowance.
	examine := func(held item) (bool, error) {
		if held.version > since {
			return true, nil
		}
		if *scanned++; *scanned > maxScannedKeys {
			return false, ErrScanLimit
		}
		return false, nil
	}
	for _, held := range transaction.store.current().ascend(start, end, bounded, false) {
		if changed, err := examine(held); changed || err != nil {
			return changed, err
		}
	}
	for deleted := range transaction.store.deleted.keys.within(start, end, bounded) {
		if changed, err := examine(deleted.item); changed || err != nil {
			return changed, err
		}
	}
	if transaction.changedKeys == nil {
		changed := newIndex()
		for key := range transaction.latest {
			changed.set(key, item{})
		}
		transaction.changedKeys = changed
	}
	for range transaction.changedKeys.within(start, end, bounded) {
		return true, nil
	}
	return false, nil
}
