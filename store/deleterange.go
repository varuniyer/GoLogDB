package store

import "slices"

// DeleteRange deletes the first limit keys of a range in the commit, in key order, and reports how many
// it deleted, the last of them, and whether the range holds more. It reads the commit's earlier changes, so it deletes a
// key that they put and leaves a key that they deleted out of the count.
func (transaction *Transaction) DeleteRange(selected Range, limit int) (deleted int, last []byte, more bool) {
	limit = max(limit, 0)
	start, end, bounded := selected.bounds()
	var put []string
	for key, at := range transaction.latest {
		if key >= start && (!bounded || key < end) && !transaction.changes[at].isDelete {
			put = append(put, key)
		}
	}
	slices.Sort(put)
	var keys []string
	currentNode := transaction.store.keys.atOrAfter(start)
	for len(keys) <= limit {
		if currentNode != nil && (!bounded || currentNode.key < end) && (len(put) == 0 || currentNode.key <= put[0]) {
			key := currentNode.key
			currentNode = currentNode.next[0]
			if len(put) > 0 && put[0] == key {
				put = put[1:]
			}
			if earlier, changed := transaction.latest[key]; changed && transaction.changes[earlier].isDelete {
				continue
			}
			keys = append(keys, key)
		} else if len(put) > 0 {
			keys, put = append(keys, put[0]), put[1:]
		} else {
			break
		}
	}
	deleted = min(limit, len(keys))
	for _, key := range keys[:deleted] {
		transaction.Delete([]byte(key))
	}
	if deleted > 0 {
		last = []byte(keys[deleted-1])
	}
	return deleted, last, len(keys) > limit
}
