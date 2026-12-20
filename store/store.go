package store

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// A Store holds one directory's log. writing serializes commits and compactions, and reading guards
// the index and the log's file. chain is the checksum of the log's last record, sequence is the number
// of the last commit, and failed is the error after which the store refuses every commit.
type Store struct {
	writing   sync.Mutex
	reading   sync.RWMutex
	keys      index
	directory string
	files     fileSystem
	segment   uint32
	log       file
	size      int64
	chain     uint32
	sequence  uint64
	failed    error
	// lock is the directory's handle, on which Open holds an advisory lock until Close.
	lock *os.File
}

// Open opens the store whose log an existing directory holds, and starts an empty log in a directory
// without one. It returns an error for a log that is damaged before its end, and for a directory
// that another open store holds, in this process or another.
func Open(directory string) (*Store, error) {
	lock, err := os.Open(directory)
	if err != nil {
		return nil, err
	}
	// The kernel releases the lock when the handle closes, which a process's end does too.
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("another store holds %s: %w", directory, err)
	}
	s, err := openOn(disk{}, directory)
	if err != nil {
		lock.Close()
		return nil, err
	}
	s.lock = lock
	return s, nil
}

func openOn(files fileSystem, directory string) (*Store, error) {
	s := &Store{directory: directory, files: files, keys: newIndex()}
	entries, err := files.ReadDirectory(directory)
	if err != nil {
		return nil, err
	}
	var segments []uint32
	for _, entry := range entries {
		if strings.HasSuffix(entry, ".tmp") {
			files.Remove(filepath.Join(directory, entry))
		} else if number, isLog := strings.CutSuffix(entry, ".log"); isLog {
			segment, err := strconv.ParseUint(number, 10, 32)
			if err != nil || len(number) != 8 {
				return nil, fmt.Errorf("the directory holds %s, whose name states no segment number", entry)
			}
			segments = append(segments, uint32(segment))
		}
	}
	// A segment that a compaction wrote holds every live record, so the newest one stands alone. Its
	// name may not be on the disk yet, so the directory is synced before the others are deleted.
	if len(segments) > 1 {
		if err := files.SyncDirectory(directory); err != nil {
			return nil, err
		}
		s.segment = slices.Max(segments)
		for _, segment := range segments {
			if segment != s.segment {
				files.Remove(s.path(segment))
			}
		}
	} else if len(segments) == 1 {
		s.segment = segments[0]
	}
	if s.log, err = files.OpenFile(s.path(s.segment), os.O_CREATE|os.O_RDWR, 0o600); err != nil {
		return nil, err
	}
	var marked bool
	if s.size, marked, err = s.replay(); err != nil {
		return nil, err
	}
	// A commit that a crash cut short ends the log, and the next commit goes in its place.
	if err := s.log.Truncate(s.size); err != nil {
		return nil, err
	}
	if _, err := s.log.Seek(s.size, io.SeekStart); err != nil {
		return nil, err
	}
	if err := s.log.Sync(); err != nil {
		return nil, err
	}
	// A crash between a commit's sync and its marker leaves a whole record at the end, which is kept.
	// The marker follows a sync here too, because the record may be in the page cache alone.
	if !marked {
		if _, err := s.log.Write(encodeMarker(s.chain)); err != nil {
			return nil, err
		}
		if err := s.log.Sync(); err != nil {
			return nil, err
		}
		s.size += headerBytes
	}
	return s, files.SyncDirectory(directory)
}

func (s *Store) path(segment uint32) string {
	return filepath.Join(s.directory, fmt.Sprintf("%08d.log", segment))
}

// replay reads the log's records into the index and returns the offset after the last whole record
// and whether a marker follows that record. A commit that a crash cut short ends the log. Any other
// bad record, and a failed read, is an error, because the records after it are lost.
func (s *Store) replay() (good int64, marked bool, err error) {
	size, err := s.log.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = s.log.Seek(0, io.SeekStart)
	}
	buffered := bufio.NewReaderSize(s.log, 1<<20)
	s.chain, marked = s.segment, true
	damaged := func() error {
		return fmt.Errorf("segment %d is damaged at offset %d of %d", s.segment, good, size)
	}
	var header [headerBytes]byte
	for err == nil && size-good >= headerBytes {
		if _, err = io.ReadFull(buffered, header[:]); err != nil {
			break
		}
		length := binary.BigEndian.Uint32(header[:])
		if binary.BigEndian.Uint32(header[4:]) != ^length {
			// A length that reached the disk without its bytes leaves a bad header before zeros alone.
			rest := make([]byte, 64<<10)
			for err == nil {
				var n int
				if n, err = buffered.Read(rest); len(bytes.Trim(rest[:n], "\x00")) > 0 {
					return good, marked, damaged()
				}
			}
			if err == io.EOF {
				err = nil
			}
			break
		}
		end := good + headerBytes + int64(length)
		if end > size {
			break
		}
		payload := make([]byte, length)
		if _, err = io.ReadFull(buffered, payload); err != nil {
			break
		}
		checksum := crc32.Update(s.chain, castagnoli, payload)
		if length == 0 && checksum == binary.BigEndian.Uint32(header[8:]) {
			good, marked = end, true
			continue
		}
		sequence, changes, offsets, whole := decodeRecord(payload)
		if checksum != binary.BigEndian.Uint32(header[8:]) || !whole {
			// A bad payload that ends with the file is a commit that a crash cut short.
			if end < size {
				err = damaged()
			}
			break
		}
		s.apply(changes, offsets, good)
		good, marked, s.chain, s.sequence = end, false, checksum, sequence
	}
	return good, marked, err
}

// apply puts the changes of a record that starts at base in the log into the index.
func (s *Store) apply(changes []change, offsets []int64, base int64) {
	for i, c := range changes {
		if c.isDelete {
			s.keys.remove(c.key)
		} else {
			s.keys.set(c.key, base+offsets[i], uint32(len(c.value)), c.version)
		}
	}
}

// Close closes the log's file. A closed store refuses every commit.
func (s *Store) Close() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	s.reading.Lock()
	defer s.reading.Unlock()
	if s.failed == nil {
		s.failed = errors.New("the store is closed")
	}
	if s.lock != nil {
		defer s.lock.Close()
	}
	return s.log.Close()
}

// A Reader reads one state of the store, which no commit changes while View runs.
type Reader struct{ store *Store }

// View runs read on the store's state after its last commit.
func (s *Store) View(read func(Reader) error) error {
	s.reading.RLock()
	defer s.reading.RUnlock()
	return read(Reader{s})
}

// value reads a node's value from the log and verifies it against the checksum that follows it.
func (s *Store) value(n *node) ([]byte, error) {
	stored := make([]byte, n.length+4)
	if _, err := s.log.ReadAt(stored, n.offset); err != nil {
		return nil, err
	}
	value := stored[:n.length]
	if valueChecksum(n.key, n.version, value) != binary.BigEndian.Uint32(stored[n.length:]) {
		return nil, fmt.Errorf("the value of %q in segment %d at offset %d is damaged", n.key, s.segment, n.offset)
	}
	return value, nil
}

// Get returns the value of a key and its version, the sequence number of the commit that put it.
func (r Reader) Get(key []byte) (value []byte, version uint64, found bool, err error) {
	at, found := r.store.keys.find(string(key))
	if !found {
		return nil, 0, false, nil
	}
	value, err = r.store.value(at)
	return value, at.version, true, err
}
