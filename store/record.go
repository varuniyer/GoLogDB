package store

import (
	"encoding/binary"
	"hash/crc32"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// A record's header holds its payload's length, the complement of that length, and the payload's
// checksum. The complement tells a damaged length from a record that the file's end cuts off.
const headerBytes = 12

// A change is a put of value under key at version, or a delete of key where isDelete is set.
type change struct {
	key      string
	value    []byte
	version  uint64
	isDelete bool
}

// valueChecksum returns the checksum that a put carries after its value. It covers the key, the
// version, and the value, so a read verifies what it returns from the index and one read of the file.
func valueChecksum(key string, version uint64, value []byte) uint32 {
	covered := binary.BigEndian.AppendUint64([]byte(key), version)
	return crc32.Update(crc32.Checksum(covered, castagnoli), castagnoli, value)
}

// writeHeader fills the header of a record whose payload follows it. The checksum continues chain,
// the checksum of the record before it or the segment's number, so a record verifies only in its own
// place in its own segment.
func writeHeader(encoded []byte, chain uint32) []byte {
	binary.BigEndian.PutUint32(encoded, uint32(len(encoded)-headerBytes))
	binary.BigEndian.PutUint32(encoded[4:], ^uint32(len(encoded)-headerBytes))
	binary.BigEndian.PutUint32(encoded[8:], crc32.Update(chain, castagnoli, encoded[headerBytes:]))
	return encoded
}

// encodeRecord returns the record of the changes that end at a commit's sequence number and, for each
// change, its value's offset within the record.
func encodeRecord(sequence uint64, changes []change, chain uint32) ([]byte, []int64) {
	encoded := binary.BigEndian.AppendUint64(make([]byte, headerBytes, 64), sequence)
	offsets := make([]int64, len(changes))
	for i, c := range changes {
		if c.isDelete {
			encoded = append(encoded, 1)
		} else {
			encoded = append(encoded, 0)
		}
		encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(c.key)))
		encoded = append(encoded, c.key...)
		if !c.isDelete {
			encoded = binary.BigEndian.AppendUint64(encoded, c.version)
			encoded = binary.BigEndian.AppendUint32(encoded, uint32(len(c.value)))
			offsets[i] = int64(len(encoded))
			encoded = append(encoded, c.value...)
			encoded = binary.BigEndian.AppendUint32(encoded, valueChecksum(c.key, c.version, c.value))
		}
	}
	return writeHeader(encoded, chain), offsets
}

// encodeMarker returns a record without a payload. A commit is acknowledged only once a marker is
// synced after its record, so a bad record before a marker is damage, and a bad record at the file's
// end is a commit that a crash cut short.
func encodeMarker(chain uint32) []byte {
	return writeHeader(make([]byte, headerBytes), chain)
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
		if !whole || payload[at] > 1 {
			return 0, nil, nil, false
		}
		c := change{key: string(payload[start:end]), isDelete: payload[at] == 1}
		at = end
		if !c.isDelete {
			if len(payload)-at < 8 {
				return 0, nil, nil, false
			}
			c.version = binary.BigEndian.Uint64(payload[at:])
			if start, end, whole = lengthPrefixed(payload, at+8); !whole {
				return 0, nil, nil, false
			}
			c.value, at = payload[start:end], end+4
			if at > len(payload) || valueChecksum(c.key, c.version, c.value) != binary.BigEndian.Uint32(payload[end:]) {
				return 0, nil, nil, false
			}
		}
		changes, offsets = append(changes, c), append(offsets, int64(start)+headerBytes)
	}
	return binary.BigEndian.Uint64(payload), changes, offsets, true
}
