package store

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// A record's header holds its payload's length, the complement of that length, and the payload's
// checksum. The complement tells a damaged length from a record that the file's end cuts off.
const headerBytes = 12

// A change is a put of value under key at version, or a delete of key where isDelete is set. A compressed put
// carries the stored bytes of its compressed value in storedBytes, and a raw put leaves storedBytes nil.
type change struct {
	key         string
	value       []byte
	storedBytes []byte
	version     uint64
	isDelete    bool
}

// logged returns the bytes that the log holds for a put's value, which are the stored bytes of a compressed put.
func (currentChange change) logged() []byte {
	if currentChange.storedBytes != nil {
		return currentChange.storedBytes
	}
	return currentChange.value
}

// valueChecksum returns the checksum that a put carries after its value. It covers the key, the
// version, and the value, so a read verifies what it returns from the index and one read of the file.
func valueChecksum(key string, version uint64, value []byte) uint32 {
	covered := binary.BigEndian.AppendUint64([]byte(key), version)
	return crc32.Update(crc32.Checksum(covered, castagnoli), castagnoli, value)
}

// writeHeader fills the header of a record whose payload follows it. The checksum continues chainedChecksum,
// the checksum of the record before it or the segment's number, so a record verifies only in its own
// place in its own segment.
func writeHeader(encoded []byte, chainedChecksum uint32) []byte {
	binary.BigEndian.PutUint32(encoded, uint32(len(encoded)-headerBytes))
	binary.BigEndian.PutUint32(encoded[4:], ^uint32(len(encoded)-headerBytes))
	binary.BigEndian.PutUint32(encoded[8:], crc32.Update(chainedChecksum, castagnoli, encoded[headerBytes:]))
	return encoded
}

// encodeRecord returns the record of the changes that end at a commit's sequence number and, for each
// change, its value's offset within the record.
func encodeRecord(sequence uint64, changes []change, chainedChecksum uint32) ([]byte, []int64) {
	encoded := binary.BigEndian.AppendUint64(make([]byte, headerBytes, 64), sequence)
	offsets := make([]int64, len(changes))
	for i, currentChange := range changes {
		switch {
		case currentChange.isDelete:
			encoded = append(encoded, 1)
		case currentChange.storedBytes != nil:
			encoded = append(encoded, 2)
		default:
			encoded = append(encoded, 0)
		}
		encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(currentChange.key)))
		encoded = append(encoded, currentChange.key...)
		if !currentChange.isDelete {
			encoded = binary.BigEndian.AppendUint64(encoded, currentChange.version)
			encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(currentChange.logged())))
			offsets[i] = int64(len(encoded))
			encoded = append(encoded, currentChange.logged()...)
			encoded = binary.BigEndian.AppendUint32(encoded, valueChecksum(currentChange.key, currentChange.version, currentChange.logged()))
		}
	}
	return writeHeader(encoded, chainedChecksum), offsets
}

// encodeMarker returns a record without a payload. A commit is acknowledged only once a marker is
// synced after its record, so a bad record before a marker is damage, and a bad record at the file's
// end is a commit that a crash cut short.
func encodeMarker(chainedChecksum uint32) []byte {
	return writeHeader(make([]byte, headerBytes), chainedChecksum)
}

// lengthPrefixed returns the bounds of the bytes after the 4-byte length at a place in a payload.
func lengthPrefixed(payload []byte, at int) (start, end int, whole bool) {
	if len(payload)-at < 4 {
		return 0, 0, false
	}
	length := int64(binary.BigEndian.Uint32(payload[at:]))
	return at + 4, at + 4 + int(length), length <= int64(len(payload)-at-4)
}

// decodeRecord reverses encodeRecord for a payload, and whole is false for a payload that encodeRecord
// cannot have written.
func decodeRecord(payload []byte) (sequence uint64, changes []change, offsets []int64, whole bool) {
	if len(payload) < 8 {
		return 0, nil, nil, false
	}
	for at := 8; at < len(payload); {
		start, end, whole := lengthPrefixed(payload, at+1)
		if !whole || payload[at] > 2 {
			return 0, nil, nil, false
		}
		currentChange := change{key: string(payload[start:end]), isDelete: payload[at] == 1}
		isCompressed := payload[at] == 2
		at = end
		if !currentChange.isDelete {
			if len(payload)-at < 8 {
				return 0, nil, nil, false
			}
			currentChange.version = binary.BigEndian.Uint64(payload[at:])
			if start, end, whole = lengthPrefixed(payload, at+8); !whole {
				return 0, nil, nil, false
			}
			currentChange.value, at = payload[start:end], end+4
			if isCompressed {
				if len(currentChange.value) < compressedHeaderBytes {
					return 0, nil, nil, false
				}
				currentChange.value, currentChange.storedBytes = nil, payload[start:end]
			}
			if at > len(payload) || valueChecksum(currentChange.key, currentChange.version, payload[start:end]) != binary.BigEndian.Uint32(payload[end:]) {
				return 0, nil, nil, false
			}
		}
		changes, offsets = append(changes, currentChange), append(offsets, int64(start)+headerBytes)
	}
	return binary.BigEndian.Uint64(payload), changes, offsets, true
}

// A logRecord is one whole record that readRecords verified, with the offsets where it starts and ends. A
// marker has no changes. A commit's chained checksum is its checksum, which the record after it continues.
type logRecord struct {
	header          [headerBytes]byte
	payload         []byte
	start, end      int64
	isMarker        bool
	chainedChecksum uint32
	sequence        uint64
	changes         []change
	offsets         []int64
}

// A damageError is a bad record that bytes follow, which only damage leaves.
type damageError struct {
	segment      uint32
	offset, size int64
}

func (damage *damageError) Error() string {
	return fmt.Sprintf("segment %d is damaged at offset %d of %d", damage.segment, damage.offset, damage.size)
}

// onlyZeros reads what remains of reader and reports whether every byte of it is zero.
func onlyZeros(reader io.Reader) (bool, error) {
	rest := make([]byte, 64<<10)
	for {
		n, err := reader.Read(rest)
		if len(bytes.Trim(rest[:n], "\x00")) > 0 {
			return false, nil
		}
		if err == io.EOF {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
}

// readRecords reads the records of a segment from reader, which holds size bytes, passes each whole
// record to visit, and returns the offset after the last one. The first record's checksum continues
// chainedChecksum, which is the segment's number for the bytes of a whole segment.
func readRecords(reader io.Reader, segment, chainedChecksum uint32, size int64, visit func(logRecord) error) (good int64, err error) {
	decode := func(record *logRecord) bool {
		var whole bool
		record.sequence, record.changes, record.offsets, whole = decodeRecord(record.payload)
		return whole
	}
	return readPrefixedRecords(reader, segment, chainedChecksum, size, decode, visit)
}

// readPrefixedRecords reads the length-prefixed records of readRecords, and decode fills a record that is not a marker and
// reports whether its payload is whole, which is what separates the format of a segment from that of an index file.
func readPrefixedRecords(reader io.Reader, segment, chainedChecksum uint32, size int64, decode func(*logRecord) bool, visit func(logRecord) error) (good int64, err error) {
	buffered := bufio.NewReaderSize(io.LimitReader(reader, size), 1<<20)
	damaged := func() error { return &damageError{segment, good, size} }
	for size-good >= headerBytes {
		var record logRecord
		if _, err = io.ReadFull(buffered, record.header[:]); err != nil {
			return good, err
		}
		length := binary.BigEndian.Uint32(record.header[:])
		if binary.BigEndian.Uint32(record.header[4:]) != ^length {
			// A length that reached the disk without its bytes leaves a bad header before zeros alone.
			zeros, err := onlyZeros(buffered)
			if err == nil && !zeros {
				err = damaged()
			}
			return good, err
		}
		record.start, record.end = good, good+headerBytes+int64(length)
		if record.end > size {
			return good, nil
		}
		record.payload = make([]byte, length)
		if _, err = io.ReadFull(buffered, record.payload); err != nil {
			return good, err
		}
		checksum := crc32.Update(chainedChecksum, castagnoli, record.payload)
		record.isMarker = length == 0 && checksum == binary.BigEndian.Uint32(record.header[8:])
		if !record.isMarker {
			whole := decode(&record)
			if checksum != binary.BigEndian.Uint32(record.header[8:]) || !whole {
				zeros, err := onlyZeros(buffered)
				if err == nil && !zeros {
					err = damaged()
				}
				return good, err
			}
			chainedChecksum = checksum
		}
		record.chainedChecksum = chainedChecksum
		if err = visit(record); err != nil {
			return good, err
		}
		good = record.end
	}
	return good, nil
}
