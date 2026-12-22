package store

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
)

const indexFileSuffix = ".index-log"

func indexPath(directory string, segment uint32) string {
	return filepath.Join(directory, fmt.Sprintf("%08d%s", segment, indexFileSuffix))
}

// indexSegment returns the segment number that the name of an index snapshot states.
func indexSegment(entry string) (segment uint32, isIndex bool) {
	number, isIndex := strings.CutSuffix(entry, indexFileSuffix)
	if !isIndex || len(number) != 8 {
		return 0, false
	}
	var parsed uint32
	for _, digit := range []byte(number) {
		if digit < '0' || digit > '9' {
			return 0, false
		}
		parsed = parsed*10 + uint32(digit-'0')
	}
	return parsed, true
}

// loadIndex replaces the store's keys and deleted-key table with the index snapshot of its segment and
// reports whether the snapshot is usable. A false result leaves the store as it was. size is the data log's size.
func (s *Store) loadIndex(size int64) bool {
	opened, err := s.files.OpenFile(indexPath(s.directory, s.segment), os.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer opened.Close()
	loaded := readIndex(opened, s.segment, func(header indexHeader) bool { return s.logEndsAt(header.covered, header.chain, size) })
	if loaded == nil {
		return false
	}
	s.keys, s.deleted = loaded.keys, loaded.deleted
	s.sequence, s.chain, s.firstSequence = loaded.header.sequence, loaded.header.chain, loaded.header.firstSequence
	s.hasSnapshot, s.covered = true, loaded.header.covered
	return true
}

// logEndsAt reports whether the data log, which holds size bytes, has a marker that ends at the covered position with chain as its checksum.
func (s *Store) logEndsAt(covered int64, chain uint32, size int64) bool {
	var marker [headerBytes]byte
	if covered < headerBytes || covered > size {
		return false
	}
	if _, err := s.log.ReadAt(marker[:], covered-headerBytes); err != nil && err != io.EOF {
		return false
	}
	return binary.BigEndian.Uint32(marker[:]) == 0 && binary.BigEndian.Uint32(marker[4:]) == math.MaxUint32 && binary.BigEndian.Uint32(marker[8:]) == chain
}

// indexTemporary returns the name that a segment's index snapshot has until publishIndexFile renames it.
func indexTemporary(directory string, segment uint32) string {
	return indexPath(directory, segment) + ".tmp"
}

// publishIndexFile leaves no temporary file behind when the rename fails.
func publishIndexFile(files fileSystem, directory string, segment uint32) error {
	err := files.Rename(indexTemporary(directory, segment), indexPath(directory, segment))
	if err != nil {
		files.Remove(indexTemporary(directory, segment))
	}
	return err
}

// writeIndexFile writes an index snapshot of a segment to its temporary name, and syncs it.
// The caller publishes it. A failure removes the temporary file.
func writeIndexFile(files fileSystem, directory string, segment uint32, header indexHeader, keys *index, offsets []int64) error {
	temporary := indexTemporary(directory, segment)
	opened, err := files.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	_, err = writeIndex(opened, segment, header, keys, offsets)
	if err == nil {
		err = opened.Sync()
	}
	if closed := opened.Close(); err == nil {
		err = closed
	}
	if err != nil {
		files.Remove(temporary)
	}
	return err
}

// writeIndexSnapshot replaces the store's index snapshot with one of its present state. The caller holds
// writing. A log that ends between a record and its marker, as a follower's can, keeps its previous snapshot.
func (s *Store) writeIndexSnapshot() error {
	if !s.logEndsAt(s.size, s.chain, s.size) {
		return nil
	}
	err := writeIndexFile(s.files, s.directory, s.segment, indexHeaderOf(&s.keys, s.deleted, s.firstSequence, s.size, s.chain, s.sequence), &s.keys, nil)
	if err == nil {
		err = publishIndexFile(s.files, s.directory, s.segment)
	}
	if err != nil {
		return fmt.Errorf("writing the index snapshot of segment %d: %w", s.segment, err)
	}
	s.hasSnapshot, s.covered = true, s.size
	return nil
}
