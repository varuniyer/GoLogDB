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
func (t *Transaction) changedSince(start, end string, bounded bool, since uint64, scanned *int) (bool, error) {
	if since > t.store.sequence {
		return false, ErrFutureSequence
	}
	if since < t.store.deleted.minimum {
		return true, nil
	}
	for _, listed := range []*index{&t.store.keys, &t.store.deleted.keys} {
		for currentNode := listed.atOrAfter(start); currentNode != nil && (!bounded || currentNode.key < end); currentNode = currentNode.next[0] {
			if currentNode.version > since {
				return true, nil
			}
			if *scanned++; *scanned > maxScannedKeys {
				return false, ErrScanLimit
			}
		}
	}
	if t.changedKeys == nil {
		changed := newIndex()
		for key := range t.latest {
			changed.set(key, 0, 0, 0, false)
		}
		t.changedKeys = &changed
	}
	currentNode := t.changedKeys.atOrAfter(start)
	return currentNode != nil && (!bounded || currentNode.key < end), nil
}
