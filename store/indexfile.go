package store

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
)

// An index file is the file NNNNNNNN.index-log of a segment. It holds the segment's keys in order with
// the place of each value, so Open reads the keys from it and replays only the data log after the position it covers.
// The file's records are length-prefixed as record.go's are, with chained checksums that start at the segment's number.
const (
	indexHeaderTag = 3
	indexChunkTag  = 1
	indexFormat    = 1
	indexMagic     = "GLIX"
)

// An indexHeader is what an index file states about the data log besides the keys: the covered position, which
// is the end offset of a marker with the log's chained checksum there, the last sequence number, and the deleted-key table.
type indexHeader struct {
	covered         int64
	chainedChecksum uint32
	sequence        uint64
	firstSequence   uint64
	minimum         uint64
	count           uint64
}

// A loadedIndex is what readIndex builds from an index file.
type loadedIndex struct {
	header  indexHeader
	keys    index
	deleted *deletedKeys
}

// readIndex reads an index file of a segment. It returns nil for a file that is partially written, damaged, of another
// segment or format, or whose header accept refuses, because the index is derived data and Open then replays the log.
func readIndex(opened file, segment uint32, accept func(indexHeader) bool) *loadedIndex {
	size, err := opened.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = opened.Seek(0, io.SeekStart)
	}
	if err != nil {
		return nil
	}
	loaded := &loadedIndex{keys: newIndex(), deleted: newDeletedKeys()}
	var build *sortedIndexBuilder
	var key []byte
	var offset int64
	refused := errors.New("the index file is refused")
	good, err := readPrefixedRecords(opened, segment, segment, size, func(*logRecord) bool { return true }, func(record logRecord) error {
		if record.isMarker {
			return refused
		}
		if build == nil {
			if record.payload[0] != indexHeaderTag || !decodeIndexHeader(record.payload, segment, loaded) || !accept(loaded.header) {
				return refused
			}
			build = newSortedIndexBuilder(&loaded.keys)
			return nil
		}
		if record.payload[0] != indexChunkTag {
			return refused
		}
		parsedHeader, fieldDecoder := loaded.header, decoder{payload: record.payload, at: 1}
		for fieldDecoder.at < len(record.payload) {
			shared, suffix := fieldDecoder.uvarint(), fieldDecoder.uvarint()
			if shared > uint64(len(key)) {
				return refused
			}
			key = append(key[:shared], fieldDecoder.bytes(suffix)...)
			offset += fieldDecoder.varint()
			lengthAndFlag, version := fieldDecoder.uvarint(), fieldDecoder.uvarint()
			length := lengthAndFlag >> 1
			if fieldDecoder.bad || length > math.MaxUint32 || offset < headerBytes || offset+int64(length)+4 > parsedHeader.covered || version == 0 || version > parsedHeader.sequence ||
				uint64(loaded.keys.count) >= parsedHeader.count || !build.add(string(key), offset, uint32(length), version, lengthAndFlag&1 == 1) {
				return refused
			}
		}
		return nil
	})
	if err != nil || good != size || build == nil || uint64(loaded.keys.count) != loaded.header.count {
		return nil
	}
	return loaded
}

// A decoder reads the varints and bytes of a payload and sets bad when one runs past the payload's end.
type decoder struct {
	payload []byte
	at      int
	bad     bool
}

func (fieldDecoder *decoder) uvarint() uint64 {
	value, n := binary.Uvarint(fieldDecoder.payload[fieldDecoder.at:])
	if n <= 0 {
		fieldDecoder.bad, n = true, len(fieldDecoder.payload)-fieldDecoder.at
	}
	fieldDecoder.at += n
	return value
}

func (fieldDecoder *decoder) varint() int64 {
	value, n := binary.Varint(fieldDecoder.payload[fieldDecoder.at:])
	if n <= 0 {
		fieldDecoder.bad, n = true, len(fieldDecoder.payload)-fieldDecoder.at
	}
	fieldDecoder.at += n
	return value
}

func (fieldDecoder *decoder) bytes(length uint64) []byte {
	if length > uint64(len(fieldDecoder.payload)-fieldDecoder.at) {
		fieldDecoder.bad, fieldDecoder.at = true, len(fieldDecoder.payload)
		return nil
	}
	fieldDecoder.at += int(length)
	return fieldDecoder.payload[fieldDecoder.at-int(length) : fieldDecoder.at]
}

func decodeIndexHeader(payload []byte, segment uint32, loaded *loadedIndex) bool {
	if len(payload) < 1+len(indexMagic)+4+4+8+4+5*8 || string(payload[1:1+len(indexMagic)]) != indexMagic {
		return false
	}
	at := 1 + len(indexMagic)
	if binary.BigEndian.Uint32(payload[at:]) != indexFormat || binary.BigEndian.Uint32(payload[at+4:]) != segment {
		return false
	}
	at += 8
	parsedHeader := &loaded.header
	parsedHeader.covered, parsedHeader.chainedChecksum = int64(binary.BigEndian.Uint64(payload[at:])), binary.BigEndian.Uint32(payload[at+8:])
	at += 12
	var numbers [5]uint64
	for i := range numbers {
		numbers[i] = binary.BigEndian.Uint64(payload[at:])
		at += 8
	}
	parsedHeader.sequence, parsedHeader.firstSequence, parsedHeader.minimum, parsedHeader.count = numbers[0], numbers[1], numbers[2], numbers[3]
	deletionCount := numbers[4]
	if parsedHeader.covered < headerBytes || parsedHeader.firstSequence > parsedHeader.sequence || parsedHeader.minimum < parsedHeader.firstSequence || parsedHeader.minimum > parsedHeader.sequence || deletionCount > uint64(deletedKeysCap) {
		return false
	}
	previous := parsedHeader.firstSequence
	loaded.deleted.minimum = parsedHeader.minimum
	for range deletionCount {
		if len(payload)-at < 4 {
			return false
		}
		length := int64(binary.BigEndian.Uint32(payload[at:]))
		at += 4
		if length > int64(len(payload)-at-8) {
			return false
		}
		key, sequence := string(payload[at:at+int(length)]), binary.BigEndian.Uint64(payload[at+int(length):])
		at += int(length) + 8
		if sequence <= previous || sequence > parsedHeader.sequence {
			return false
		}
		previous = sequence
		loaded.deleted.keys.set(key, 0, 0, sequence, false)
		loaded.deleted.queue = append(loaded.deleted.queue, deletion{key, sequence})
	}
	return at == len(payload)
}
