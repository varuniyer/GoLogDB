package store

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
)

// A SegmentSummary describes a segment that verified: its number, the sequence number of its last commit, its
// size in bytes, and the SHA-256 of its bytes.
type SegmentSummary struct {
	Segment  uint32
	Sequence uint64
	Size     int64
	SHA256   [sha256.Size]byte
}

func (summary SegmentSummary) String() string {
	return fmt.Sprintf("segment %d, sequence %d, %d bytes, sha256 %x", summary.Segment, summary.Sequence, summary.Size, summary.SHA256)
}

// Verify checks the one segment that a directory holds. The segment must end exactly at a marker, with
// every record's checksum and every put's value checksum holding.
func Verify(directory string) (SegmentSummary, error) { return verifyOn(disk{}, directory) }

func verifyOn(files fileSystem, directory string) (SegmentSummary, error) {
	entries, err := files.ReadDirectory(directory)
	if err != nil {
		return SegmentSummary{}, err
	}
	segments, err := logSegments(entries)
	if err != nil {
		return SegmentSummary{}, err
	}
	if len(segments) != 1 {
		return SegmentSummary{}, fmt.Errorf("%s holds %d segments, and verify takes one", directory, len(segments))
	}
	opened, err := files.OpenFile(segmentPath(directory, segments[0]), os.O_RDONLY, 0)
	if err != nil {
		return SegmentSummary{}, err
	}
	defer opened.Close()
	return verifyFile(opened, segments[0])
}

func verifyFile(opened file, segment uint32) (SegmentSummary, error) {
	summary := SegmentSummary{Segment: segment}
	size, err := opened.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = opened.Seek(0, io.SeekStart)
	}
	if err != nil {
		return summary, err
	}
	hash, marked := sha256.New(), true
	good, err := readRecords(opened, segment, segment, size, func(record logRecord) error {
		hash.Write(record.header[:])
		hash.Write(record.payload)
		marked = record.isMarker
		if !marked {
			summary.Sequence = record.sequence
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
