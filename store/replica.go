package store

import (
	"bytes"
	"fmt"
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

// AppendLog appends a chunk of the primary's records of a segment, the log's present one or the one after it, which must
// continue the log. It checks each record against the chained checksum and leaves the log as it was for a chunk that fails.
// One write holds the records up to each commit's record, so a power cut leaves a partially written record last.
func (store *Store) AppendLog(segment uint32, chunk []byte) error {
	store.writing.Lock()
	present, chainedChecksum, sequence, failed := store.segment, store.chainedChecksum, store.sequence, store.failed
	store.writing.Unlock()
	if failed != nil {
		return failed
	}
	if segment != present && segment != present+1 {
		return fmt.Errorf("the segment %d does not follow the store's %d", segment, present)
	}
	records, chainedChecksum, sequence, err := checkRecords(chunk, segment, chainedChecksum, sequence)
	if err != nil {
		return err
	}
	if segment != present {
		store.checkpointing.Lock()
		err := store.merge()
		store.writing.Lock()
		if err == nil && !store.marked {
			err = fmt.Errorf("the segment %d ends before a marker", store.segment)
		}
		if err == nil {
			err = store.rotate(segment)
		}
		store.writing.Unlock()
		if err != nil {
			store.checkpointing.Unlock()
			return err
		}
		// A failed checkpoint keeps the frozen changes, which the next segment's checkpoint writes first.
		go func() {
			defer store.checkpointing.Unlock()
			store.merge()
		}()
	}
	if len(records) == 0 {
		return nil
	}
	store.writing.Lock()
	defer store.writing.Unlock()
	if store.failed != nil {
		return store.failed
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
	delta := store.delta.clone()
	for _, record := range records {
		applyChanges(delta, record.changes)
	}
	store.reading.Lock()
	store.delta, store.size, store.chainedChecksum, store.sequence, store.marked = delta, store.size+int64(len(chunk)), chainedChecksum, sequence, records[len(records)-1].isMarker
	store.notify()
	store.reading.Unlock()
	for _, record := range records {
		store.deleted.record(record.changes, record.sequence)
	}
	return nil
}
