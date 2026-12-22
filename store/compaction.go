package store

import (
	"encoding/binary"
	"os"
)

// A compaction writes groupBytes of keys and values to a record, and one is due once the log passes
// four times the live bytes plus compactSlack. Both are variables so that a test can lower them.
var groupBytes, compactSlack = 1 << 20, int64(64 << 20)

// Compact writes the live records to a new segment that replaces the log.
func (s *Store) Compact() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.failed != nil {
		return s.failed
	}
	return s.compact()
}

// CompactIfDue compacts a log that has outgrown its live records and returns the compaction's
// error. A caller runs it after its commits, which stay committed whatever it returns.
func (s *Store) CompactIfDue() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.failed != nil || s.size <= 4*s.keys.liveBytes+compactSlack {
		return s.failed
	}
	return s.compact()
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
	groupSize, chain := 0, next
	flush := func() error {
		encoded, within := encodeRecord(s.sequence, group, chain)
		chain = binary.BigEndian.Uint32(encoded[8:])
		for _, offset := range within {
			offsets = append(offsets, written+offset)
		}
		written += int64(len(encoded))
		group, groupSize = group[:0], 0
		_, err := compacted.Write(encoded)
		return err
	}
	for at := s.keys.head.next[0]; at != nil && err == nil; at = at.next[0] {
		var storedBytes []byte
		if storedBytes, err = s.appendStored(nil, at); err == nil {
			moved := change{key: at.key, value: storedBytes, version: at.version}
			if at.isCompressed {
				moved.value, moved.storedBytes = nil, storedBytes
			}
			group = append(group, moved)
			if groupSize += len(at.key) + len(storedBytes); groupSize > groupBytes {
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
		_, err = compacted.Write(encodeMarker(chain))
	}
	if err == nil {
		err = compacted.Sync()
	}
	if err != nil {
		compacted.Close()
		s.files.Remove(temporary)
		return err
	}
	if err = s.files.Rename(temporary, s.path(next)); err == nil {
		err = s.files.SyncDirectory(s.directory)
	}
	if err != nil {
		compacted.Close()
		s.failed = err
		return err
	}
	s.reading.Lock()
	i := 0
	for at := s.keys.head.next[0]; at != nil; at = at.next[0] {
		at.offset = offsets[i]
		i++
	}
	old, obsolete := s.log, s.path(s.segment)
	s.log, s.segment, s.size, s.chain = compacted, next, written, chain
	s.notify()
	s.reading.Unlock()
	old.Close()
	s.files.Remove(obsolete)
	return s.files.SyncDirectory(s.directory)
}
