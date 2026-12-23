package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"math"
)

// An index file is the file NNNNNNNN.index-log of a segment. It holds the segment's keys in order with
// the place of each value, so Open reads the keys from it and replays only the data log after the position it covers.
// The file's records are length-prefixed as record.go's are, with chained checksums that start at the segment's number.
const (
	indexHeaderTag  = 3
	indexChunkTag   = 1
	indexFormat     = 1
	indexChunkBytes = 1 << 20
	indexMagic      = "GLIX"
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
	deletions       []deletion
}

// indexHeaderOf returns the indexHeader of a log of a segment that ends at a marker at the covered position. The deleted-key table keeps the
// deletions after the segment's first sequence number alone, which are the ones that a replay of the segment rebuilds.
func indexHeaderOf(keys *index, deleted *deletedKeys, firstSequence uint64, covered int64, chainedChecksum uint32, sequence uint64) indexHeader {
	header := indexHeader{covered: covered, chainedChecksum: chainedChecksum, sequence: sequence, firstSequence: firstSequence, minimum: max(deleted.minimum, firstSequence), count: uint64(keys.count)}
	for _, deletedEntry := range deleted.queue[deleted.head:] {
		if deletedEntry.sequence > firstSequence {
			header.deletions = append(header.deletions, deletedEntry)
		}
	}
	return header
}

// writeIndex writes an index file of keys to writer and returns its size. A non-nil offsets gives the value offset of
// each key in order in place of the node's.
func writeIndex(writer io.Writer, segment uint32, headerToWrite indexHeader, keys *index, offsets []int64) (int64, error) {
	// A small index file takes small buffers, so that a store of a few keys allocates little.
	bufferBytes := min(indexChunkBytes, 4096+keys.count*40)
	buffered := bufio.NewWriterSize(writer, bufferBytes)
	chainedChecksum, written := segment, int64(0)
	emit := func(record []byte) error {
		chainedChecksum = binary.BigEndian.Uint32(writeHeader(record, chainedChecksum)[8:])
		written += int64(len(record))
		_, err := buffered.Write(record)
		return err
	}
	header := append(make([]byte, headerBytes, 128), indexHeaderTag)
	header = append(header, indexMagic...)
	header = binary.BigEndian.AppendUint32(header, indexFormat)
	header = binary.BigEndian.AppendUint32(header, segment)
	header = binary.BigEndian.AppendUint64(header, uint64(headerToWrite.covered))
	header = binary.BigEndian.AppendUint32(header, headerToWrite.chainedChecksum)
	for _, number := range []uint64{headerToWrite.sequence, headerToWrite.firstSequence, headerToWrite.minimum, headerToWrite.count, uint64(len(headerToWrite.deletions))} {
		header = binary.BigEndian.AppendUint64(header, number)
	}
	for _, deletedEntry := range headerToWrite.deletions {
		header = binary.BigEndian.AppendUint32(header, uint32(len(deletedEntry.key)))
		header = append(header, deletedEntry.key...)
		header = binary.BigEndian.AppendUint64(header, deletedEntry.sequence)
	}
	if err := emit(header); err != nil {
		return written, err
	}
	chunk, previousKey, previousOffset := append(make([]byte, headerBytes, bufferBytes), indexChunkTag), "", int64(0)
	i := 0
	for currentNode := keys.head.next[0]; currentNode != nil; currentNode = currentNode.next[0] {
		offset := currentNode.offset
		if offsets != nil {
			offset = offsets[i]
		}
		i++
		shared := 0
		for shared < len(previousKey) && shared < len(currentNode.key) && previousKey[shared] == currentNode.key[shared] {
			shared++
		}
		chunk = binary.AppendUvarint(chunk, uint64(shared))
		chunk = binary.AppendUvarint(chunk, uint64(len(currentNode.key)-shared))
		chunk = append(chunk, currentNode.key[shared:]...)
		chunk = binary.AppendVarint(chunk, offset-previousOffset)
		compressed := uint64(0)
		if currentNode.isCompressed {
			compressed = 1
		}
		chunk = binary.AppendUvarint(chunk, uint64(currentNode.length)<<1|compressed)
		chunk = binary.AppendUvarint(chunk, currentNode.version)
		previousKey, previousOffset = currentNode.key, offset
		if len(chunk) >= indexChunkBytes {
			if err := emit(chunk); err != nil {
				return written, err
			}
			chunk = append(chunk[:headerBytes], indexChunkTag)
		}
	}
	if len(chunk) > headerBytes+1 {
		if err := emit(chunk); err != nil {
			return written, err
		}
	}
	return written, buffered.Flush()
}

// A loadedIndex is what readIndex builds from an index file, and size is the file's size.
type loadedIndex struct {
	header  indexHeader
	keys    index
	deleted *deletedKeys
	size    int64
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
	loaded := &loadedIndex{keys: newIndex(), deleted: newDeletedKeys(), size: size}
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
