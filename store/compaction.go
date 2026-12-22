package store

import (
	"encoding/binary"
	"os"
)

// A compaction writes groupBytes of keys and values to a record, and one is due once the log passes
// four times the live bytes plus compactionMinimumExtraBytes. Both are variables so that a test can lower them.
var groupBytes, compactionMinimumExtraBytes = 1 << 20, int64(64 << 20)

// Compact writes the live records to a new segment that replaces the log.
func (s *Store) Compact() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.failed != nil {
		return s.failed
	}
	return s.compact()
}

// CompactIfDue compacts a log that has outgrown its live records, and otherwise writes an index file that is due.
// It returns the error of that work. A caller runs it after its commits, which stay committed whatever it returns.
func (s *Store) CompactIfDue() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if s.size > 4*s.keys.liveBytes+compactionMinimumExtraBytes {
		return s.compact()
	}
	return s.writeIndexIfDue()
}

// compact writes every live record to a new segment, which replaces the old one once it is synced
// and renamed. A failure before the rename leaves the store as it was. From the rename on, the next
// open would take the new segment alone, so a failure there stops the store.
func (s *Store) compact() error {
	next := s.segment + 1
	temporary := s.path(next) + ".tmp"
	compacted, err := s.files.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	var offsets []int64
	var written int64
	var group []change
	groupSize, chainedChecksum := 0, next
	flush := func() error {
		encoded, within := encodeRecord(s.sequence, group, chainedChecksum)
		chainedChecksum = binary.BigEndian.Uint32(encoded[8:])
		for _, offset := range within {
			offsets = append(offsets, written+offset)
		}
		written += int64(len(encoded))
		group, groupSize = group[:0], 0
		_, err := compacted.Write(encoded)
		return err
	}
	for currentNode := s.keys.head.next[0]; currentNode != nil && err == nil; currentNode = currentNode.next[0] {
		var storedBytes []byte
		if storedBytes, err = s.appendStored(nil, currentNode); err == nil {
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
		s.files.Remove(temporary)
		return err
	}
	// A failed write of the index file leaves indexed false and the compaction going.
	var indexSize int64
	indexed := s.useIndexFiles
	if indexed {
		indexSize, err = writeIndexFile(s.files, s.directory, next, indexHeaderOf(&s.keys, newDeletedKeys(), s.sequence, written, chainedChecksum, s.sequence), &s.keys, offsets)
		indexed = err == nil
	}
	if err = s.files.Rename(temporary, s.path(next)); err == nil {
		indexed = indexed && publishIndexFile(s.files, s.directory, next) == nil
		err = s.files.SyncDirectory(s.directory)
	}
	if err != nil {
		compacted.Close()
		s.failed = err
		return err
	}
	s.reading.Lock()
	i := 0
	for currentNode := s.keys.head.next[0]; currentNode != nil; currentNode = currentNode.next[0] {
		currentNode.offset = offsets[i]
		i++
	}
	old, obsolete, obsoleteIndex := s.log, s.path(s.segment), indexPath(s.directory, s.segment)
	s.log, s.segment, s.size, s.chainedChecksum, s.firstSequence = compacted, next, written, chainedChecksum, s.sequence
	s.hasIndexFile, s.covered, s.indexSize, s.indexFailed = false, 0, 0, false
	if indexed {
		s.hasIndexFile, s.covered, s.indexSize = true, written, indexSize
	}
	s.notify()
	s.reading.Unlock()
	old.Close()
	s.files.Remove(obsolete)
	s.files.Remove(obsoleteIndex)
	return s.files.SyncDirectory(s.directory)
}
