package store

import (
	"encoding/binary"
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

// indexSegment returns the segment number that the name of an index file states.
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

// loadIndex replaces the store's keys and deleted-key table with the index file of its segment and
// reports whether the index file is usable. A false result leaves the store as it was. size is the data log's size.
func (store *Store) loadIndex(size int64) bool {
	opened, err := store.files.OpenFile(indexPath(store.directory, store.segment), os.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer opened.Close()
	loaded := readIndex(opened, store.segment, func(header indexHeader) bool { return store.logEndsAt(header.covered, header.chainedChecksum, size) })
	if loaded == nil {
		return false
	}
	store.keys, store.deleted = loaded.keys, loaded.deleted
	store.sequence, store.chainedChecksum, store.firstSequence = loaded.header.sequence, loaded.header.chainedChecksum, loaded.header.firstSequence
	store.hasIndexFile, store.covered = true, loaded.header.covered
	return true
}

// logEndsAt reports whether the data log, which holds size bytes, has a marker that ends at the covered position with chainedChecksum as its checksum.
func (store *Store) logEndsAt(covered int64, chainedChecksum uint32, size int64) bool {
	var marker [headerBytes]byte
	if covered < headerBytes || covered > size {
		return false
	}
	if _, err := store.log.ReadAt(marker[:], covered-headerBytes); err != nil && err != io.EOF {
		return false
	}
	return binary.BigEndian.Uint32(marker[:]) == 0 && binary.BigEndian.Uint32(marker[4:]) == math.MaxUint32 && binary.BigEndian.Uint32(marker[8:]) == chainedChecksum
}

// indexTemporary returns the name that a segment's index file has until publishIndexFile renames it.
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

// writeIndexFile writes an index file of a segment to its temporary name and syncs it.
// The caller publishes it. A failure removes the temporary file.
func writeIndexFile(files fileSystem, directory string, segment uint32, header indexHeader, keys *index, offsets []int64) error {
	temporary := indexTemporary(directory, segment)
	opened, err := files.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	err = writeIndex(opened, segment, header, keys, offsets)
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

// replaceIndexFile replaces the store's index file with one of its present state. The caller holds
// writing. A log that ends between a record and its marker, as a replica's can, keeps its previous index file.
func (store *Store) replaceIndexFile() error {
	if !store.logEndsAt(store.size, store.chainedChecksum, store.size) {
		return nil
	}
	err := writeIndexFile(store.files, store.directory, store.segment, indexHeaderOf(&store.keys, store.deleted, store.firstSequence, store.size, store.chainedChecksum, store.sequence), &store.keys, nil)
	if err == nil {
		err = publishIndexFile(store.files, store.directory, store.segment)
	}
	if err != nil {
		return fmt.Errorf("writing the index file of segment %d: %w", store.segment, err)
	}
	store.hasIndexFile, store.covered = true, store.size
	return nil
}

// compareStores returns what two stores of one segment hold differently, or the empty string when their
// keys, places, versions, sizes, chained checksums, sequence numbers, and deleted-key tables are equal.
func compareStores(first, second *Store) string {
	switch {
	case first.size != second.size || first.chainedChecksum != second.chainedChecksum || first.sequence != second.sequence || first.firstSequence != second.firstSequence:
		return "the size, chained checksum, or sequence number"
	case first.keys.count != second.keys.count || first.keys.liveBytes != second.keys.liveBytes:
		return "the number or size of the keys"
	case first.deleted.minimum != second.deleted.minimum || !slices.Equal(first.deleted.queue[first.deleted.head:], second.deleted.queue[second.deleted.head:]):
		return "the deleted-key table"
	}
	for currentNode, otherNode := first.keys.head.next[0], second.keys.head.next[0]; currentNode != nil && otherNode != nil; currentNode, otherNode = currentNode.next[0], otherNode.next[0] {
		if currentNode.key != otherNode.key || currentNode.offset != otherNode.offset || currentNode.length != otherNode.length || currentNode.version != otherNode.version || currentNode.isCompressed != otherNode.isCompressed || currentNode.previous.key != otherNode.previous.key {
			return fmt.Sprintf("the key %q", currentNode.key)
		}
	}
	return ""
}
