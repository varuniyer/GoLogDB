package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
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

// These constants are the defaults of SetIndexSnapshot.
const (
	DefaultIndexSyncBytes    = 64 << 20
	DefaultIndexRewriteRatio = 1.0
)

// SetIndexSnapshot sets the sync bytes and the rewrite ratio that the trigger in docs/format.md's Index Snapshot states.
func (s *Store) SetIndexSnapshot(syncBytes int64, rewriteRatio float64) error {
	if syncBytes < 1 || rewriteRatio < 0 || math.IsNaN(rewriteRatio) || math.IsInf(rewriteRatio, 0) {
		return errors.New("the index snapshot takes sync bytes of at least 1 and a rewrite ratio of at least 0")
	}
	s.writing.Lock()
	defer s.writing.Unlock()
	s.indexSyncBytes, s.indexRewriteRatio = syncBytes, rewriteRatio
	return nil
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
	s.hasSnapshot, s.covered, s.indexSize = true, loaded.header.covered, loaded.size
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

// writeIndexFile writes an index snapshot of a segment to its temporary name, syncs it, and returns its size.
// The caller publishes it. A failure removes the temporary file.
func writeIndexFile(files fileSystem, directory string, segment uint32, header indexHeader, keys *index, offsets []int64) (int64, error) {
	temporary := indexTemporary(directory, segment)
	opened, err := files.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return 0, err
	}
	written, err := writeIndex(opened, segment, header, keys, offsets)
	if err == nil {
		err = opened.Sync()
	}
	if closed := opened.Close(); err == nil {
		err = closed
	}
	if err != nil {
		files.Remove(temporary)
	}
	return written, err
}

// writeIndexSnapshot replaces the store's index snapshot with one of its present state. The caller holds
// writing. A log that ends between a record and its marker, as a follower's can, keeps its previous snapshot.
func (s *Store) writeIndexSnapshot() error {
	if !s.logEndsAt(s.size, s.chain, s.size) {
		return nil
	}
	written, err := writeIndexFile(s.files, s.directory, s.segment, indexHeaderOf(&s.keys, s.deleted, s.firstSequence, s.size, s.chain, s.sequence), &s.keys, nil)
	if err == nil {
		err = publishIndexFile(s.files, s.directory, s.segment)
	}
	if err != nil {
		return fmt.Errorf("writing the index snapshot of segment %d: %w", s.segment, err)
	}
	s.hasSnapshot, s.covered, s.indexSize, s.indexFailed = true, s.size, written, false
	return nil
}

// writeIndexIfDue writes an index snapshot once the data log has outgrown the covered position by the amounts that
// SetIndexSnapshot states. The caller holds writing. A failed write postpones the next attempt by the same growth.
func (s *Store) writeIndexIfDue() error {
	base := s.covered
	if s.indexFailed {
		base = s.indexFailedAt
	}
	if !s.useIndexSnapshots || s.failed != nil || s.size-base < max(s.indexSyncBytes, int64(s.indexRewriteRatio*float64(s.indexSize))) {
		return nil
	}
	err := s.writeIndexSnapshot()
	if err != nil {
		s.indexFailed, s.indexFailedAt = true, s.size
	}
	return err
}

// WriteIndexIfDue serves a store that never compacts, as a follower's does.
func (s *Store) WriteIndexIfDue() error {
	s.writing.Lock()
	defer s.writing.Unlock()
	return s.writeIndexIfDue()
}

// RebuildIndex replays the data log of a directory and writes a new index snapshot of it.
func RebuildIndex(directory string) error {
	s, err := openDirectory(directory, false)
	if err != nil {
		return err
	}
	s.writing.Lock()
	s.files.Remove(indexPath(directory, s.segment))
	err = s.writeIndexSnapshot()
	s.writing.Unlock()
	return errors.Join(err, s.Close())
}

// compareStores returns what two stores of one segment hold differently, or the empty string when their
// keys, places, versions, sizes, chains, sequence numbers, and deleted-key tables are equal.
func compareStores(a, b *Store) string {
	switch {
	case a.size != b.size || a.chain != b.chain || a.sequence != b.sequence || a.firstSequence != b.firstSequence:
		return "the size, chain, or sequence number"
	case a.keys.count != b.keys.count || a.keys.liveBytes != b.keys.liveBytes:
		return "the number or size of the keys"
	case a.deleted.minimum != b.deleted.minimum || !slices.Equal(a.deleted.queue[a.deleted.head:], b.deleted.queue[b.deleted.head:]):
		return "the deleted-key table"
	}
	for x, y := a.keys.head.next[0], b.keys.head.next[0]; x != nil && y != nil; x, y = x.next[0], y.next[0] {
		if x.key != y.key || x.offset != y.offset || x.length != y.length || x.version != y.version || x.isCompressed != y.isCompressed || x.previous.key != y.previous.key {
			return fmt.Sprintf("the key %q", x.key)
		}
	}
	return ""
}
