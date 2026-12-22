package store

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
)

// A Summary describes a segment that verified: its number, the sequence number of its last commit, its
// size in bytes, and the SHA-256 of its bytes.
type Summary struct {
	Segment  uint32
	Sequence uint64
	Size     int64
	SHA256   [sha256.Size]byte
}

func (s Summary) String() string {
	return fmt.Sprintf("segment %d, sequence %d, %d bytes, sha256 %x", s.Segment, s.Sequence, s.Size, s.SHA256)
}

// Verify checks the one segment that a directory holds. The segment must end exactly at a marker, with
// every record's checksum and every put's value checksum holding.
func Verify(directory string) (Summary, error) { return verifyOn(disk{}, directory) }

func verifyOn(files fileSystem, directory string) (Summary, error) {
	entries, err := files.ReadDirectory(directory)
	if err != nil {
		return Summary{}, err
	}
	segments, err := logSegments(entries)
	if err != nil {
		return Summary{}, err
	}
	if len(segments) != 1 {
		return Summary{}, fmt.Errorf("%s holds %d segments, and verify takes one", directory, len(segments))
	}
	opened, err := files.OpenFile(segmentPath(directory, segments[0]), os.O_RDONLY, 0)
	if err != nil {
		return Summary{}, err
	}
	defer opened.Close()
	return verifyFile(opened, segments[0])
}

func verifyFile(opened file, segment uint32) (Summary, error) {
	summary := Summary{Segment: segment}
	size, err := opened.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = opened.Seek(0, io.SeekStart)
	}
	if err != nil {
		return summary, err
	}
	hash, marked := sha256.New(), true
	good, err := readRecords(opened, segment, segment, size, func(r logRecord) error {
		hash.Write(r.header[:])
		hash.Write(r.payload)
		marked = r.isMarker
		if !marked {
			summary.Sequence = r.sequence
		}
		return nil
	})
	if err != nil {
		return summary, err
	}
	if good != size || !marked {
		return summary, fmt.Errorf("segment %d does not end at a marker, and its last whole record ends at offset %d of %d", segment, good, size)
	}
	summary.Size = size
	copy(summary.SHA256[:], hash.Sum(nil))
	return summary, nil
}

// An IndexSummary describes an index snapshot that VerifyIndex found equal to a replay of the data log: the
// covered position in bytes, and the number of keys.
type IndexSummary struct {
	Covered int64
	Keys    int
}

func (s IndexSummary) String() string {
	return fmt.Sprintf("index snapshot covers %d bytes and %d keys and equals a replay of the data log", s.Covered, s.Keys)
}

// VerifyIndex verifies the directory's segment as Verify does, then loads the segment's index snapshot and its
// remaining data log, replays the whole data log, and requires the two states to be equal.
func VerifyIndex(directory string) (Summary, IndexSummary, error) {
	summary, err := Verify(directory)
	if err != nil {
		return summary, IndexSummary{}, err
	}
	opened, err := os.Open(segmentPath(directory, summary.Segment))
	if err != nil {
		return summary, IndexSummary{}, err
	}
	defer opened.Close()
	scratch := func() *Store {
		return &Store{directory: directory, files: disk{}, segment: summary.Segment, log: opened, keys: newIndex(), deleted: newDeletedKeys(), chain: summary.Segment}
	}
	replayed, indexed := scratch(), scratch()
	if _, _, err = replayed.replay(0, summary.Size); err != nil {
		return summary, IndexSummary{}, err
	}
	if !indexed.loadIndex(summary.Size) {
		return summary, IndexSummary{}, fmt.Errorf("segment %d has no index snapshot that matches its data log", summary.Segment)
	}
	if _, _, err = indexed.replay(indexed.covered, summary.Size); err != nil {
		return summary, IndexSummary{}, err
	}
	if difference := compareStores(replayed, indexed); difference != "" {
		return summary, IndexSummary{}, fmt.Errorf("segment %d: an open from the index snapshot and a replay differ in %s", summary.Segment, difference)
	}
	return summary, IndexSummary{Covered: indexed.covered, Keys: indexed.keys.count}, nil
}
