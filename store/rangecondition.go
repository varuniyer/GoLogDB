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
	for _, listed := range []*index{&transaction.store.keys, &transaction.store.deleted.keys} {
		for currentNode := listed.atOrAfter(start); currentNode != nil && (!bounded || currentNode.key < end); currentNode = currentNode.next[0] {
			if currentNode.version > since {
				return true, nil
			}
			if *scanned++; *scanned > maxScannedKeys {
				return false, ErrScanLimit
			}
		}
	}
	if transaction.changedKeys == nil {
		changed := newIndex()
		for key := range transaction.latest {
			changed.set(key, 0, 0, 0, false)
		}
		transaction.changedKeys = &changed
	}
	currentNode := transaction.changedKeys.atOrAfter(start)
	return currentNode != nil && (!bounded || currentNode.key < end), nil
}
