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
	store.covered = loaded.header.covered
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
