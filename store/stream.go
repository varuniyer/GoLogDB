package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// These are the states of a ReadLog answer. LogData holds records, or none for a position that equals
// the log's size. LogTrimmed says that the log has trimmed the segment asked for, whose changes a
// checkpoint holds. LogDiverged says that the position belongs to another history than this log.
const (
	LogData = iota
	LogTrimmed
	LogDiverged
)

// A LogRead is the answer of ReadLog or of Retention.ReadCheckpoint, with the segment that Data belongs to, that segment's size, and the
// sequence number that the store held when it answered. Data holds whole records that end at or below Size.
type LogRead struct {
	State    byte
	Segment  uint32
	Size     int64
	Sequence uint64
	Data     []byte
}

// AtEnd reports whether the answer to a read in segment holds empty data and stays in that segment.
func (read LogRead) AtEnd(segment uint32) bool { return len(read.Data) == 0 && read.Segment == segment }

// A LogPosition is where a store's log ends: its segment, the segment's size, the last commit's sequence
// number, and the last 12 bytes of the segment.
type LogPosition struct {
	Segment  uint32
	Size     int64
	Sequence uint64
	Tail     []byte
}

// notify wakes every goroutine that waits on Changed. The caller holds reading for writing.
func (store *Store) notify() {
	close(store.changed)
	store.changed = make(chan struct{})
}

// Changed returns a channel that closes when the log next grows, a segment starts, or a copy of a checkpoint finishes.
func (store *Store) Changed() <-chan struct{} {
	store.reading.RLock()
	defer store.reading.RUnlock()
	return store.changed
}

// LogPosition returns where the log ends.
func (store *Store) LogPosition() (LogPosition, error) {
	store.reading.RLock()
	defer store.reading.RUnlock()
	position := LogPosition{Segment: store.segment, Size: store.size, Sequence: store.sequence}
	if store.size < headerBytes {
		return position, nil
	}
	position.Tail = make([]byte, headerBytes)
	_, err := store.log.ReadAt(position.Tail, store.size-headerBytes)
	return position, err
}

// ReadLog returns whole records after offset of a segment, at most most bytes unless the first record is longer, and none
// past the last acknowledged commit. The 12 bytes before the offset must match this log, which shows that the caller holds
// a prefix of it. A position at the end of an earlier segment continues at the start of the next.
func (store *Store) ReadLog(segment uint32, offset int64, tail []byte, most int) (LogRead, error) {
	store.reading.RLock()
	defer store.reading.RUnlock()
	read := LogRead{State: LogData, Segment: store.segment, Size: store.size, Sequence: store.sequence}
	if segment > store.segment {
		read.State = LogDiverged
		return read, nil
	}
	for moved := false; ; {
		opened, err := store.files.OpenFile(store.path(segment), os.O_RDONLY, 0)
		if errors.Is(err, os.ErrNotExist) {
			read.State = LogTrimmed
			return read, nil
		}
		if err != nil {
			return read, err
		}
		defer opened.Close()
		size := store.size
		if segment < store.segment {
			if size, err = opened.Seek(0, io.SeekEnd); err != nil {
				return read, err
			}
		}
		if offset < 0 || offset > size || (offset == 0) != (len(tail) == 0) || offset > 0 && (offset < headerBytes || len(tail) != headerBytes) {
			read.State = LogDiverged
			return read, nil
		}
		if offset > 0 {
			held := make([]byte, headerBytes)
			if _, err := opened.ReadAt(held, offset-headerBytes); err != nil {
				return read, err
			}
			if !bytes.Equal(held, tail) {
				read.State = LogDiverged
				return read, nil
			}
		}
		// A read moves to one segment at most, so a replica learns of each segment, an empty one too.
		if offset == size && segment < store.segment && !moved {
			segment, offset, tail, moved = segment+1, 0, nil, true
			continue
		}
		read.Segment, read.Size = segment, size
		buffer := make([]byte, min(size-offset, int64(max(most, headerBytes))))
		if _, err := opened.ReadAt(buffer, offset); err != nil && !(errors.Is(err, io.EOF) && len(buffer) == 0) {
			return read, err
		}
		whole := 0
		for len(buffer)-whole >= headerBytes {
			next := whole + headerBytes + int(binary.BigEndian.Uint32(buffer[whole:]))
			if next > len(buffer) {
				break
			}
			whole = next
		}
		if whole == 0 && len(buffer) >= headerBytes {
			// The first record is longer than most, and the commit that holds it is whole below the size.
			length := int64(binary.BigEndian.Uint32(buffer))
			if offset+headerBytes+length > size {
				return read, fmt.Errorf("the record at offset %d of segment %d ends past the size %d", offset, segment, size)
			}
			buffer = make([]byte, headerBytes+length)
			if _, err := opened.ReadAt(buffer, offset); err != nil {
				return read, err
			}
			whole = len(buffer)
		}
		read.Data = buffer[:whole]
		return read, nil
	}
}
