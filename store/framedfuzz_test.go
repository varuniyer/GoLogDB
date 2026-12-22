package store

import (
	"encoding/binary"
	"hash/crc32"
	"testing"
)

// FuzzReplayFramed gives the store records whose headers verify and whose payloads are arbitrary.
// The fuzzer's bytes are a sequence of payloads, each after one byte that holds its length.
func FuzzReplayFramed(f *testing.F) {
	put, _ := encodeRecord(1, []change{{key: "k", value: []byte("v"), version: 1}}, 0)
	remove, _ := encodeRecord(2, []change{{key: "k", isDelete: true}, {key: "l", value: nil, version: 2}}, 0)
	var valid []byte
	for _, record := range [][]byte{put, remove} {
		valid = append(append(valid, byte(len(record)-headerBytes)), record[headerBytes:]...)
	}
	f.Add(valid)
	f.Add(append(valid, 0))
	f.Add([]byte{14, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 'k'})
	f.Add([]byte{0, 1, 2, 5, 1, 0, 0, 0, 9})
	f.Fuzz(func(t *testing.T, framed []byte) {
		var log []byte
		chainedChecksum := uint32(0)
		for len(framed) > 0 {
			length := min(int(framed[0]), len(framed)-1)
			payload := framed[1 : 1+length]
			framed = framed[1+length:]
			chainedChecksum = crc32.Update(chainedChecksum, castagnoli, payload)
			log = binary.BigEndian.AppendUint32(log, uint32(length))
			log = binary.BigEndian.AppendUint32(log, ^uint32(length))
			log = append(binary.BigEndian.AppendUint32(log, chainedChecksum), payload...)
		}
		replayed(t, log)
	})
}
