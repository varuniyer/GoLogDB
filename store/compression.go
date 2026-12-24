package store

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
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
func (store *Store) SetCompression(minimumBytes, level int) error {
	if minimumBytes < 0 || level < flate.BestSpeed || level > flate.BestCompression {
		return fmt.Errorf("compression takes a minimum of at least 0 bytes and a level from %d to %d", flate.BestSpeed, flate.BestCompression)
	}
	store.writing.Lock()
	defer store.writing.Unlock()
	store.compression = &compression{minimum: minimumBytes, level: level}
	return nil
}

// compressChanges returns the changes with each put that compresses replaced by its stored bytes. It
// returns the argument itself when no put compresses. The caller holds writing.
func (store *Store) compressChanges(changes []change) ([]change, error) {
	if store.compression == nil {
		return changes, nil
	}
	var storedChanges []change
	var number uint32
	var dictionary []byte
	looked := false
	for i, currentChange := range changes {
		if currentChange.isDelete || len(currentChange.value) < max(store.compression.minimum, 1) || len(currentChange.value) > maxValueBytes || isDictionaryKey(currentChange.key) {
			continue
		}
		if !looked {
			var err error
			if number, looked = store.current().highestDictionary(), true; number != 0 {
				if dictionary, err = store.current().dictionary(number); err != nil {
					return nil, err
				}
			}
		}
		if shrunk, ok := store.deflate(currentChange.value, number, dictionary); ok {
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
func (store *Store) deflate(value []byte, number uint32, dictionary []byte) ([]byte, bool) {
	if store.compression.writer == nil || store.compression.writerNumber != number {
		store.compression.writer, _ = flate.NewWriterDict(io.Discard, store.compression.level, dictionary)
		store.compression.writerNumber = number
	}
	out := bytes.NewBuffer(binary.BigEndian.AppendUint32(make([]byte, 0, len(value)/2+compressedHeaderBytes), number))
	store.compression.writer.Reset(out)
	_, err := store.compression.writer.Write(value)
	if err == nil {
		err = store.compression.writer.Close()
	}
	return out.Bytes(), err == nil && out.Len() < len(value)
}

var storedBuffers = sync.Pool{New: func() any { return new([]byte) }}

var inflaters sync.Pool

// appendStored appends to destination the stored bytes of a key's item, which it reads from the log and verifies
// against the checksum that follows them. A nil destination gives a new slice, which an empty value leaves distinct from nil.
func (state snapshot) appendStored(destination []byte, key string, held item) ([]byte, error) {
	start, size := len(destination), int(held.length)+4
	destination = slices.Grow(destination, size)[:start+size]
	if _, err := state.store.log.ReadAt(destination[start:], held.offset); err != nil {
		return destination[:start], err
	}
	if valueChecksum(key, held.version, destination[start:start+int(held.length)]) != binary.BigEndian.Uint32(destination[start+int(held.length):]) {
		return destination[:start], fmt.Errorf("the value of %q in segment %d at offset %d is damaged", key, state.store.segment, held.offset)
	}
	return destination[:start+int(held.length)], nil
}

// appendValue appends the value of a key's item to destination, and inflates a compressed value.
func (state snapshot) appendValue(destination []byte, key string, held item) ([]byte, error) {
	if !held.isCompressed {
		return state.appendStored(destination, key, held)
	}
	buffer := storedBuffers.Get().(*[]byte)
	defer storedBuffers.Put(buffer)
	stored, err := state.appendStored((*buffer)[:0], key, held)
	*buffer = stored
	if err != nil {
		return destination, err
	}
	damaged := func(why error) error {
		return fmt.Errorf("the value of %q in segment %d at offset %d is damaged: %w", key, state.store.segment, held.offset, why)
	}
	var dictionary []byte
	if number := binary.BigEndian.Uint32(stored); number != 0 {
		if dictionary, err = state.dictionary(number); err != nil {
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
