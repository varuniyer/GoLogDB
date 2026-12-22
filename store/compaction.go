package store

import (
	"encoding/binary"
	"os"
)

// A compaction writes groupBytes of keys and values to a record, and one is due once the log passes
// four times the live bytes plus compactionMinimumExtraBytes. Both are variables so that a test can lower them.
var groupBytes, compactionMinimumExtraBytes = 1 << 20, int64(64 << 20)

// Compact writes the live records to a new segment that replaces the log.
func (store *Store) Compact() error {
	store.writing.Lock()
	defer store.writing.Unlock()
	if store.failed != nil {
		return store.failed
	}
	return store.compact()
}

// CompactIfDue compacts a log that has outgrown its live records, and otherwise writes an index file that is due.
// It returns the error of that work. A caller runs it after its commits, which stay committed whatever it returns.
func (store *Store) CompactIfDue() error {
	store.writing.Lock()
	defer store.writing.Unlock()
	if store.failed != nil {
		return store.failed
	}
	if store.size > 4*store.keys.liveBytes+compactionMinimumExtraBytes {
		return store.compact()
	}
	return store.writeIndexIfDue()
}

// compact writes every live record to a new segment, which replaces the old one once it is synced
// and renamed. A failure before the rename leaves the store as it was. From the rename on, the next
// open would take the new segment alone, so a failure there stops the store.
func (store *Store) compact() error {
	next := store.segment + 1
	temporary := store.path(next) + ".tmp"
	compacted, err := store.files.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	var offsets []int64
	var written int64
	var group []change
	groupSize, chainedChecksum := 0, next
	flush := func() error {
		encoded, within := encodeRecord(store.sequence, group, chainedChecksum)
		chainedChecksum = binary.BigEndian.Uint32(encoded[8:])
		for _, offset := range within {
			offsets = append(offsets, written+offset)
		}
		written += int64(len(encoded))
		group, groupSize = group[:0], 0
		_, err := compacted.Write(encoded)
		return err
	}
	for currentNode := store.keys.head.next[0]; currentNode != nil && err == nil; currentNode = currentNode.next[0] {
		var storedBytes []byte
		if storedBytes, err = store.appendStored(nil, currentNode); err == nil {
			moved := change{key: currentNode.key, value: storedBytes, version: currentNode.version}
			if currentNode.isCompressed {
				moved.value, moved.storedBytes = nil, storedBytes
			}
			group = append(group, moved)
			if groupSize += len(currentNode.key) + len(storedBytes); groupSize > groupBytes {
				err = flush()
			}
		}
	}
	// A segment without a key still holds one record, which carries the sequence number.
	if err == nil && (len(group) > 0 || written == 0) {
		err = flush()
	}
	if err == nil {
		written += headerBytes
		_, err = compacted.Write(encodeMarker(chainedChecksum))
	}
	if err == nil {
		err = compacted.Sync()
	}
	if err != nil {
		compacted.Close()
		store.files.Remove(temporary)
		return err
	}
	// A failed write of the index file leaves indexed false and the compaction going.
	var indexSize int64
	indexed := store.useIndexFiles
	if indexed {
		indexSize, err = writeIndexFile(store.files, store.directory, next, indexHeaderOf(&store.keys, newDeletedKeys(), store.sequence, written, chainedChecksum, store.sequence), &store.keys, offsets)
		indexed = err == nil
	}
	if err = store.files.Rename(temporary, store.path(next)); err == nil {
		indexed = indexed && publishIndexFile(store.files, store.directory, next) == nil
		err = store.files.SyncDirectory(store.directory)
	}
	if err != nil {
		compacted.Close()
		store.failed = err
		return err
	}
	store.reading.Lock()
	i := 0
	for currentNode := store.keys.head.next[0]; currentNode != nil; currentNode = currentNode.next[0] {
		currentNode.offset = offsets[i]
		i++
	}
	old, obsolete, obsoleteIndex := store.log, store.path(store.segment), indexPath(store.directory, store.segment)
	store.log, store.segment, store.size, store.chainedChecksum, store.firstSequence = compacted, next, written, chainedChecksum, store.sequence
	store.hasIndexFile, store.covered, store.indexSize, store.indexFailed = false, 0, 0, false
	if indexed {
		store.hasIndexFile, store.covered, store.indexSize = true, written, indexSize
	}
	store.notify()
	store.reading.Unlock()
	old.Close()
	store.files.Remove(obsolete)
	store.files.Remove(obsoleteIndex)
	return store.files.SyncDirectory(store.directory)
}
