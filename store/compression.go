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

// The stored bytes of a compressed value are a header of 4 zero bytes and then the deflate stream.
const compressedHeaderBytes = 4

// A compression holds the settings of SetCompression and the writer that a commit reuses.
type compression struct {
	minimum, level int
	writer         *flate.Writer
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
func (s *Store) compressChanges(changes []change) []change {
	if s.compression == nil {
		return changes
	}
	var storedChanges []change
	for i, c := range changes {
		if c.isDelete || len(c.value) < max(s.compression.minimum, 1) || len(c.value) > maxValueBytes {
			continue
		}
		if shrunk, ok := s.deflate(c.value); ok {
			if storedChanges == nil {
				storedChanges = append([]change(nil), changes...)
			}
			storedChanges[i].storedBytes = shrunk
		}
	}
	if storedChanges == nil {
		return changes
	}
	return storedChanges
}

// deflate returns a value's stored bytes and whether they are shorter than the value.
func (s *Store) deflate(value []byte) ([]byte, bool) {
	if s.compression.writer == nil {
		s.compression.writer, _ = flate.NewWriter(io.Discard, s.compression.level)
	}
	out := bytes.NewBuffer(binary.BigEndian.AppendUint32(make([]byte, 0, len(value)/2+compressedHeaderBytes), 0))
	s.compression.writer.Reset(out)
	_, err := s.compression.writer.Write(value)
	if err == nil {
		err = s.compression.writer.Close()
	}
	return out.Bytes(), err == nil && out.Len() < len(value)
}

var storedBuffers = sync.Pool{New: func() any { return new([]byte) }}

var inflaters sync.Pool

// appendValue appends a node's value to dst after it reads the value from the log and verifies it
// against the checksum that follows it, and inflates a compressed value.
func (s *Store) appendValue(dst []byte, n *node) ([]byte, error) {
	if !n.isCompressed {
		return s.appendStored(dst, n)
	}
	buffer := storedBuffers.Get().(*[]byte)
	defer storedBuffers.Put(buffer)
	stored, err := s.appendStored((*buffer)[:0], n)
	*buffer = stored
	if err != nil {
		return dst, err
	}
	damaged := func(why error) error {
		return fmt.Errorf("the value of %q in segment %d at offset %d is damaged: %w", n.key, s.segment, n.offset, why)
	}
	var inflater io.ReadCloser
	if pooled, ok := inflaters.Get().(io.ReadCloser); ok {
		inflater = pooled
		inflater.(flate.Resetter).Reset(bytes.NewReader(stored[compressedHeaderBytes:]), nil)
	} else {
		inflater = flate.NewReader(bytes.NewReader(stored[compressedHeaderBytes:]))
	}
	defer inflaters.Put(inflater)
	start := len(dst)
	out := bytes.NewBuffer(dst)
	if _, err = out.ReadFrom(io.LimitReader(inflater, maxValueBytes+1)); err != nil {
		return dst, damaged(err)
	}
	if out.Len()-start > maxValueBytes {
		return dst, damaged(errors.New("it inflates past the largest value"))
	}
	return out.Bytes(), nil
}
