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
