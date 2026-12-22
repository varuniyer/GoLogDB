package store

import (
	"bytes"
	"encoding/binary"
	"testing"
)

var recordChanges = []change{
	{key: "a", value: []byte("first"), version: 7},
	{key: "gone", isDelete: true},
	{key: "", value: []byte{}, version: 3},
	{key: "long", value: bytes.Repeat([]byte("v"), 300), version: 9},
}

func TestDecodeRecordReversesEncodeRecord(t *testing.T) {
	encoded, offsets := encodeRecord(9, recordChanges, 5)
	sequence, changes, decodedOffsets, whole := decodeRecord(encoded[headerBytes:])
	if !whole || sequence != 9 || len(changes) != len(recordChanges) {
		t.Fatalf("the record decodes to sequence %d and %d changes, whole %v", sequence, len(changes), whole)
	}
	for i, expected := range recordChanges {
		got := changes[i]
		if got.key != expected.key || got.isDelete != expected.isDelete || got.version != expected.version || !bytes.Equal(got.value, expected.value) {
			t.Errorf("change %d decodes to %+v", i, got)
		}
		if expected.isDelete {
			continue
		}
		if offsets[i] != decodedOffsets[i] || !bytes.Equal(encoded[offsets[i]:offsets[i]+int64(len(expected.value))], expected.value) {
			t.Errorf("change %d has its value at offset %d of the record, and the decoder gives %d", i, offsets[i], decodedOffsets[i])
		}
	}
}

func TestHeaderHoldsTheLengthItsComplementAndTheChainedChecksum(t *testing.T) {
	encoded, _ := encodeRecord(1, recordChanges, 5)
	length := binary.BigEndian.Uint32(encoded)
	if int(length) != len(encoded)-headerBytes || binary.BigEndian.Uint32(encoded[4:]) != ^length {
		t.Errorf("the header states the length %d and the complement %x for a payload of %d bytes", length, encoded[4:8], len(encoded)-headerBytes)
	}
	elsewhere, _ := encodeRecord(1, recordChanges, 6)
	if bytes.Equal(encoded[8:headerBytes], elsewhere[8:headerBytes]) {
		t.Error("the same payload has the same checksum after two different chained checksums")
	}
	if marker := encodeMarker(5); !bytes.Equal(marker, []byte{0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 5}) {
		t.Errorf("the marker after the chained checksum 5 is %x", marker)
	}
}

// TestDecodeRecordRefusesCutPayloads cuts a payload at every length. The cuts that end a change are
// whole payloads, and the test computes them from the sizes of the changes.
func TestDecodeRecordRefusesCutPayloads(t *testing.T) {
	encoded, _ := encodeRecord(9, recordChanges, 5)
	payload := encoded[headerBytes:]
	boundaries := map[int]bool{8: true}
	end := 8
	for _, currentChange := range recordChanges {
		if currentChange.isDelete {
			end += 1 + 4 + len(currentChange.key)
		} else {
			end += 1 + 4 + len(currentChange.key) + 8 + 4 + len(currentChange.value) + 4
		}
		boundaries[end] = true
	}
	if end != len(payload) {
		t.Fatalf("the changes take %d bytes and the payload %d", end, len(payload))
	}
	for cut := range payload {
		if _, _, _, whole := decodeRecord(payload[:cut]); whole != boundaries[cut] {
			t.Errorf("a payload cut at %d bytes decodes with whole %v", cut, whole)
		}
	}
}

func TestDecodeRecordRefusesChangedPayloads(t *testing.T) {
	encoded, offsets := encodeRecord(9, recordChanges, 5)
	payload := encoded[headerBytes:]
	for name, place := range map[string]int{
		"the byte that tells a put from a delete": 8,
		"a key's length":     9,
		"a version":          8 + 1 + 4 + 1 + 7,
		"a value":            int(offsets[0]) - headerBytes,
		"a value's checksum": int(offsets[0]) - headerBytes + len(recordChanges[0].value),
	} {
		changed := bytes.Clone(payload)
		changed[place] ^= 0x40
		if _, _, _, whole := decodeRecord(changed); whole {
			t.Errorf("a payload with a flipped bit in %s decodes", name)
		}
	}
}
