package store

import (
	"bytes"
	"errors"
	"fmt"
	"os"
)

// checkRecords reads a chunk of whole records whose first record's checksum continues chainedChecksum. It returns the
// records and the chained checksum and sequence number after them, where sequence is the number before them.
func checkRecords(chunk []byte, segment, chainedChecksum uint32, sequence uint64) (records []logRecord, after uint32, last uint64, err error) {
	after, last = chainedChecksum, sequence
	good, err := readRecords(bytes.NewReader(chunk), segment, chainedChecksum, int64(len(chunk)), func(r logRecord) error {
		if !r.isMarker {
			last = r.sequence
		}
		records, after = append(records, r), r.chainedChecksum
		return nil
	})
	if err == nil && good != int64(len(chunk)) {
		err = fmt.Errorf("the chunk holds %d bytes, and its records end at %d", len(chunk), good)
	}
	return records, after, last, err
}

// AppendLog appends a chunk of the primary's records to the log, which they must continue. It checks every
// record's checksum against the log's chained checksum, and it leaves the log as it was for a chunk that fails a check. One
// write holds the records up to each commit's record, so a power cut leaves a partly written record last.
func (s *Store) AppendLog(chunk []byte) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.failed != nil {
		return s.failed
	}
	records, chainedChecksum, sequence, err := checkRecords(chunk, s.segment, s.chainedChecksum, s.sequence)
	if err != nil || len(records) == 0 {
		return err
	}
	start := 0
	for i, r := range records {
		if !r.isMarker || i == len(records)-1 {
			if _, err := s.log.Write(chunk[start:r.end]); err != nil {
				s.failed = err
				return err
			}
			if err := s.log.Sync(); err != nil {
				s.failed = err
				return err
			}
			start = int(r.end)
		}
	}
	s.reading.Lock()
	for _, r := range records {
		applyChanges(&s.keys, r.changes, r.offsets, s.size+r.start)
	}
	s.size, s.chainedChecksum, s.sequence = s.size+int64(len(chunk)), chainedChecksum, sequence
	s.notify()
	s.reading.Unlock()
	for _, r := range records {
		s.deleted.record(r.changes, r.sequence)
	}
	return nil
}

// A SegmentCopy is a segment that a follower receives in place of its own, because the primary compacted.
// It holds the records in a temporary file and its own index until Finish swaps them in. One goroutine
// uses it, and Store calls may run beside it.
type SegmentCopy struct {
	store               *Store
	segment             uint32
	temporary           string
	file                file
	keys                index
	deleted             *deletedKeys
	size                int64
	chainedChecksum     uint32
	sequence            uint64
	tail                []byte
	sawMarker, atMarker bool
	started             bool
	firstSequence       uint64
}

// BeginSegmentCopy starts a segment copy by segment, which is the number of the primary's new segment.
func (s *Store) BeginSegmentCopy(segment uint32) (*SegmentCopy, error) {
	temporary := s.path(segment) + ".tmp"
	opened, err := s.files.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return &SegmentCopy{store: s, segment: segment, temporary: temporary, file: opened, keys: newIndex(), deleted: newDeletedKeys(), chainedChecksum: segment}, nil
}

// Position returns the number of the segment, the bytes received, and the last 12 of them, which are what
// a ReadLog request names to continue.
func (r *SegmentCopy) Position() (segment uint32, size int64, tail []byte) {
	return r.segment, r.size, r.tail
}

func (r *SegmentCopy) Append(chunk []byte) error {
	records, chainedChecksum, sequence, err := checkRecords(chunk, r.segment, r.chainedChecksum, r.sequence)
	if err != nil || len(records) == 0 {
		return err
	}
	if _, err := r.file.Write(chunk); err != nil {
		return err
	}
	for _, record := range records {
		applyChanges(&r.keys, record.changes, record.offsets, r.size+record.start)
		if !record.isMarker {
			if !r.started {
				r.deleted.minimum, r.firstSequence = record.sequence, record.sequence
			}
			r.started = true
			r.deleted.record(record.changes, record.sequence)
		}
		r.sawMarker, r.atMarker = r.sawMarker || record.isMarker, record.isMarker
	}
	r.size, r.chainedChecksum, r.sequence, r.tail = r.size+int64(len(chunk)), chainedChecksum, sequence, bytes.Clone(chunk[len(chunk)-headerBytes:])
	return nil
}

// Complete reports whether the bytes received end at a marker after the first marker, which is a state
// that the primary acknowledged.
func (r *SegmentCopy) Complete() bool { return r.sawMarker && r.atMarker }

func (r *SegmentCopy) Abort() {
	r.file.Close()
	r.store.files.Remove(r.temporary)
}

// Finish syncs the new segment, renames it into place, and makes it the store's log in place of the old
// segment. A failure before the rename leaves the store as it was, and one after it stops the store.
func (r *SegmentCopy) Finish() error {
	if !r.Complete() {
		return errors.New("the segment copy ends before a marker")
	}
	s := r.store
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.failed != nil {
		return s.failed
	}
	err := r.file.Sync()
	var indexSize int64
	indexed := err == nil && s.useIndexFiles
	if indexed {
		indexSize, err = writeIndexFile(s.files, s.directory, r.segment, indexHeaderOf(&r.keys, r.deleted, r.firstSequence, r.size, r.chainedChecksum, r.sequence), &r.keys, nil)
		indexed, err = err == nil, nil
	}
	if err == nil {
		if err = s.files.Rename(r.temporary, s.path(r.segment)); err == nil {
			indexed = indexed && publishIndexFile(s.files, s.directory, r.segment) == nil
			err = s.files.SyncDirectory(s.directory)
		}
	}
	if err != nil {
		r.file.Close()
		s.failed = err
		return err
	}
	s.reading.Lock()
	old, obsolete, obsoleteIndex := s.log, s.path(s.segment), indexPath(s.directory, s.segment)
	s.log, s.keys, s.deleted, s.segment, s.size, s.chainedChecksum, s.sequence = r.file, r.keys, r.deleted, r.segment, r.size, r.chainedChecksum, r.sequence
	s.firstSequence, s.hasIndexFile, s.covered, s.indexSize, s.indexFailed = r.firstSequence, false, 0, 0, false
	if indexed {
		s.hasIndexFile, s.covered, s.indexSize = true, r.size, indexSize
	}
	s.dictionaries.Clear()
	s.notify()
	s.reading.Unlock()
	old.Close()
	s.files.Remove(obsolete)
	s.files.Remove(obsoleteIndex)
	return s.files.SyncDirectory(s.directory)
}
