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
	good, err := readRecords(bytes.NewReader(chunk), segment, chainedChecksum, int64(len(chunk)), func(record logRecord) error {
		if !record.isMarker {
			last = record.sequence
		}
		records, after = append(records, record), record.chainedChecksum
		return nil
	})
	if err == nil && good != int64(len(chunk)) {
		err = fmt.Errorf("the chunk holds %d bytes, and its records end at %d", len(chunk), good)
	}
	return records, after, last, err
}

// AppendLog appends a chunk of the primary's records to the log, which they must continue. It checks every
// record's checksum against the log's chained checksum, and it leaves the log as it was for a chunk that fails a check. One
// write holds the records up to each commit's record, so a power cut leaves a partially written record last.
func (store *Store) AppendLog(chunk []byte) error {
	store.writing.Lock()
	defer store.writing.Unlock()
	if store.failed != nil {
		return store.failed
	}
	records, chainedChecksum, sequence, err := checkRecords(chunk, store.segment, store.chainedChecksum, store.sequence)
	if err != nil || len(records) == 0 {
		return err
	}
	start := 0
	for i, record := range records {
		if !record.isMarker || i == len(records)-1 {
			if _, err := store.log.Write(chunk[start:record.end]); err != nil {
				store.failed = err
				return err
			}
			if err := store.log.Sync(); err != nil {
				store.failed = err
				return err
			}
			start = int(record.end)
		}
	}
	store.reading.Lock()
	for _, record := range records {
		applyChanges(&store.keys, record.changes, record.offsets, store.size+record.start)
	}
	store.size, store.chainedChecksum, store.sequence = store.size+int64(len(chunk)), chainedChecksum, sequence
	store.notify()
	store.reading.Unlock()
	for _, record := range records {
		store.deleted.record(record.changes, record.sequence)
	}
	return nil
}

// A SegmentCopy is a segment that a replica receives in place of its own, because the primary compacted.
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
func (store *Store) BeginSegmentCopy(segment uint32) (*SegmentCopy, error) {
	temporary := store.path(segment) + ".tmp"
	opened, err := store.files.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return &SegmentCopy{store: store, segment: segment, temporary: temporary, file: opened, keys: newIndex(), deleted: newDeletedKeys(), chainedChecksum: segment}, nil
}

// Position returns the number of the segment, the bytes received, and the last 12 of them, which are what
// a ReadLog request names to continue.
func (segmentCopy *SegmentCopy) Position() (segment uint32, size int64, tail []byte) {
	return segmentCopy.segment, segmentCopy.size, segmentCopy.tail
}

func (segmentCopy *SegmentCopy) Append(chunk []byte) error {
	records, chainedChecksum, sequence, err := checkRecords(chunk, segmentCopy.segment, segmentCopy.chainedChecksum, segmentCopy.sequence)
	if err != nil || len(records) == 0 {
		return err
	}
	if _, err := segmentCopy.file.Write(chunk); err != nil {
		return err
	}
	for _, record := range records {
		applyChanges(&segmentCopy.keys, record.changes, record.offsets, segmentCopy.size+record.start)
		if !record.isMarker {
			if !segmentCopy.started {
				segmentCopy.deleted.minimum, segmentCopy.firstSequence = record.sequence, record.sequence
			}
			segmentCopy.started = true
			segmentCopy.deleted.record(record.changes, record.sequence)
		}
		segmentCopy.sawMarker, segmentCopy.atMarker = segmentCopy.sawMarker || record.isMarker, record.isMarker
	}
	segmentCopy.size, segmentCopy.chainedChecksum, segmentCopy.sequence, segmentCopy.tail = segmentCopy.size+int64(len(chunk)), chainedChecksum, sequence, bytes.Clone(chunk[len(chunk)-headerBytes:])
	return nil
}

// Complete reports whether the bytes received end at a marker after the first marker, which is a state
// that the primary acknowledged.
func (segmentCopy *SegmentCopy) Complete() bool { return segmentCopy.sawMarker && segmentCopy.atMarker }

func (segmentCopy *SegmentCopy) Abort() {
	segmentCopy.file.Close()
	segmentCopy.store.files.Remove(segmentCopy.temporary)
}

// Finish syncs the new segment, renames it into place, and makes it the store's log in place of the old
// segment. A failure before the rename leaves the store as it was, and one after it stops the store.
func (segmentCopy *SegmentCopy) Finish() error {
	if !segmentCopy.Complete() {
		return errors.New("the segment copy ends before a marker")
	}
	store := segmentCopy.store
	store.writing.Lock()
	defer store.writing.Unlock()
	if store.failed != nil {
		return store.failed
	}
	err := segmentCopy.file.Sync()
	var indexSize int64
	indexed := err == nil && store.useIndexFiles
	if indexed {
		indexSize, err = writeIndexFile(store.files, store.directory, segmentCopy.segment, indexHeaderOf(&segmentCopy.keys, segmentCopy.deleted, segmentCopy.firstSequence, segmentCopy.size, segmentCopy.chainedChecksum, segmentCopy.sequence), &segmentCopy.keys, nil)
		indexed, err = err == nil, nil
	}
	if err == nil {
		if err = store.files.Rename(segmentCopy.temporary, store.path(segmentCopy.segment)); err == nil {
			indexed = indexed && publishIndexFile(store.files, store.directory, segmentCopy.segment) == nil
			err = store.files.SyncDirectory(store.directory)
		}
	}
	if err != nil {
		segmentCopy.file.Close()
		store.failed = err
		return err
	}
	store.reading.Lock()
	old, obsolete, obsoleteIndex := store.log, store.path(store.segment), indexPath(store.directory, store.segment)
	store.log, store.keys, store.deleted, store.segment, store.size, store.chainedChecksum, store.sequence = segmentCopy.file, segmentCopy.keys, segmentCopy.deleted, segmentCopy.segment, segmentCopy.size, segmentCopy.chainedChecksum, segmentCopy.sequence
	store.firstSequence, store.hasIndexFile, store.covered, store.indexSize, store.indexFailed = segmentCopy.firstSequence, false, 0, 0, false
	if indexed {
		store.hasIndexFile, store.covered, store.indexSize = true, segmentCopy.size, indexSize
	}
	store.dictionaries.Clear()
	store.notify()
	store.reading.Unlock()
	old.Close()
	store.files.Remove(obsolete)
	store.files.Remove(obsoleteIndex)
	return store.files.SyncDirectory(store.directory)
}
