package store

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

// maxValueBytes is the largest value that the store compresses and that a compressed value may inflate to.
const maxValueBytes = 64 << 20

// The stored bytes of a compressed value are a header of 4 bytes, which hold its dictionary's number, and then the deflate stream.
const compressedHeaderBytes = 4

// A compression holds the settings of SetCompression and the writer that a commit reuses.
type compression struct {
	minimum, level int
	writer         *flate.Writer
	writerNumber   uint32
}

// SetCompression makes the store's later commits compress each value of at least minimumBytes bytes with
// deflate at a level from 1 to 9. A store compresses values only after this call, and every store reads compressed values.
func (s *Store) SetCompression(minimumBytes, level int) error {
	if minimumBytes < 0 || level < flate.BestSpeed || level > flate.BestCompression {
		return fmt.Errorf("compression takes a minimum of at least 0 bytes and a level from %d to %d", flate.BestSpeed, flate.BestCompression)
	}
	s.writing.Lock()
	defer s.writing.Unlock()
	s.compression = &compression{minimum: minimumBytes, level: level}
	return nil
}

// compressChanges returns the changes with each put that compresses replaced by its stored bytes. It
// returns the argument itself when no put compresses. The caller holds writing.
func (s *Store) compressChanges(changes []change) ([]change, error) {
	if s.compression == nil {
		return changes, nil
	}
	var storedChanges []change
	var number uint32
	var dictionary []byte
	looked := false
	for i, c := range changes {
		if c.isDelete || len(c.value) < max(s.compression.minimum, 1) || len(c.value) > maxValueBytes || isDictionaryKey(c.key) {
			continue
		}
		if !looked {
			var err error
			if number, looked = s.highestDictionary(), true; number != 0 {
				if dictionary, err = s.dictionary(number); err != nil {
					return nil, err
				}
			}
		}
		if shrunk, ok := s.deflate(c.value, number, dictionary); ok {
			if storedChanges == nil {
				storedChanges = append([]change(nil), changes...)
			}
			storedChanges[i].storedBytes = shrunk
		}
	}
	if storedChanges == nil {
		return changes, nil
	}
	return storedChanges, nil
}

// deflate returns a value's stored bytes, which name the dictionary numbered number whose bytes are dictionary, and
// whether they are shorter than the value.
func (s *Store) deflate(value []byte, number uint32, dictionary []byte) ([]byte, bool) {
	if s.compression.writer == nil || s.compression.writerNumber != number {
		s.compression.writer, _ = flate.NewWriterDict(io.Discard, s.compression.level, dictionary)
		s.compression.writerNumber = number
	}
	out := bytes.NewBuffer(binary.BigEndian.AppendUint32(make([]byte, 0, len(value)/2+compressedHeaderBytes), number))
	s.compression.writer.Reset(out)
	_, err := s.compression.writer.Write(value)
	if err == nil {
		err = s.compression.writer.Close()
	}
	return out.Bytes(), err == nil && out.Len() < len(value)
}

var storedBuffers = sync.Pool{New: func() any { return new([]byte) }}

var inflaters sync.Pool

// appendValue appends a node's value to destination after it reads the value from the log and verifies it
// against the checksum that follows it, and inflates a compressed value.
func (s *Store) appendValue(destination []byte, n *node) ([]byte, error) {
	if !n.isCompressed {
		return s.appendStored(destination, n)
	}
	buffer := storedBuffers.Get().(*[]byte)
	defer storedBuffers.Put(buffer)
	stored, err := s.appendStored((*buffer)[:0], n)
	*buffer = stored
	if err != nil {
		return destination, err
	}
	damaged := func(why error) error {
		return fmt.Errorf("the value of %q in segment %d at offset %d is damaged: %w", n.key, s.segment, n.offset, why)
	}
	var dictionary []byte
	if number := binary.BigEndian.Uint32(stored); number != 0 {
		if dictionary, err = s.dictionary(number); err != nil {
			return destination, damaged(err)
		}
	}
	var inflater io.ReadCloser
	if pooled, ok := inflaters.Get().(io.ReadCloser); ok {
		inflater = pooled
		inflater.(flate.Resetter).Reset(bytes.NewReader(stored[compressedHeaderBytes:]), dictionary)
	} else {
		inflater = flate.NewReaderDict(bytes.NewReader(stored[compressedHeaderBytes:]), dictionary)
	}
	defer inflaters.Put(inflater)
	start := len(destination)
	out := bytes.NewBuffer(destination)
	if _, err = out.ReadFrom(io.LimitReader(inflater, maxValueBytes+1)); err != nil {
		return destination, damaged(err)
	}
	if out.Len()-start > maxValueBytes {
		return destination, damaged(errors.New("it inflates past the largest value"))
	}
	return out.Bytes(), nil
}
