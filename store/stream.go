package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// These are the states of a ReadLog answer. LogData holds records, or none for a position that equals
// the log's size. LogSegmentGone names the segment that replaced the one asked for. LogDiverged says
// that the position belongs to another history than this log.
const (
	LogData = iota
	LogSegmentGone
	LogDiverged
)

// A LogRead is the answer of ReadLog, with the segment, size, and sequence number that the store held
// when it answered. Data holds whole records that end at or below Size.
type LogRead struct {
	State    byte
	Segment  uint32
	Size     int64
	Sequence uint64
	Data     []byte
}

// A LogPosition is where a store's log ends: its segment, its size, the last commit's sequence number,
// and the last 12 bytes of the log.
type LogPosition struct {
	Segment  uint32
	Size     int64
	Sequence uint64
	Tail     []byte
}

// notify wakes every goroutine that waits on Changed. The caller holds reading for writing.
func (s *Store) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// Changed returns a channel that closes when the log next grows or a compaction replaces it.
func (s *Store) Changed() <-chan struct{} {
	s.reading.RLock()
	defer s.reading.RUnlock()
	return s.changed
}

// LogPosition returns where the log ends.
func (s *Store) LogPosition() (LogPosition, error) {
	s.reading.RLock()
	defer s.reading.RUnlock()
	position := LogPosition{Segment: s.segment, Size: s.size, Sequence: s.sequence}
	if s.size < headerBytes {
		return position, nil
	}
	position.Tail = make([]byte, headerBytes)
	_, err := s.log.ReadAt(position.Tail, s.size-headerBytes)
	return position, err
}

// ReadLog returns whole records after offset, at most most bytes unless the first record is longer, and
// none past the last acknowledged commit. The segment, the offset, and the 12 bytes before it must match
// this log, which shows that the caller holds a prefix of it.
func (s *Store) ReadLog(segment uint32, offset int64, tail []byte, most int) (LogRead, error) {
	s.reading.RLock()
	defer s.reading.RUnlock()
	read := LogRead{State: LogData, Segment: s.segment, Size: s.size, Sequence: s.sequence}
	if segment != s.segment {
		read.State = LogSegmentGone
		return read, nil
	}
	if offset < 0 || offset > s.size || (offset == 0) != (len(tail) == 0) || offset > 0 && (offset < headerBytes || len(tail) != headerBytes) {
		read.State = LogDiverged
		return read, nil
	}
	if offset > 0 {
		held := make([]byte, headerBytes)
		if _, err := s.log.ReadAt(held, offset-headerBytes); err != nil {
			return read, err
		}
		if !bytes.Equal(held, tail) {
			read.State = LogDiverged
			return read, nil
		}
	}
	buffer := make([]byte, min(s.size-offset, int64(max(most, headerBytes))))
	if _, err := s.log.ReadAt(buffer, offset); err != nil && !(errors.Is(err, io.EOF) && len(buffer) == 0) {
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
		if offset+headerBytes+length > s.size {
			return read, fmt.Errorf("the record at offset %d of segment %d ends past the size %d", offset, s.segment, s.size)
		}
		buffer = make([]byte, headerBytes+length)
		if _, err := s.log.ReadAt(buffer, offset); err != nil {
			return read, err
		}
		whole = len(buffer)
	}
	read.Data = buffer[:whole]
	return read, nil
}
