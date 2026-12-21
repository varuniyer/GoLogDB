package store

import (
	"crypto/sha256"
	"testing"
)

// FuzzVerify gives verify arbitrary bytes as a segment of number 0. It must accept exactly the logs that
// the reference reading finds whole and ending at a marker, and give each one's sequence number, size, and hash.
func FuzzVerify(f *testing.F) {
	valid := validLog()
	_, ends, _ := referenceReplay(valid)
	f.Add(valid)
	f.Add(valid[:ends[len(ends)-2]])
	f.Add(valid[:len(valid)-1])
	f.Add(append(append([]byte(nil), valid...), 0))
	f.Add([]byte{})
	f.Add(make([]byte, 64))
	f.Add(encodeMarker(0))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 1, 2, 3, 4, 5})
	f.Fuzz(func(t *testing.T, log []byte) {
		summary, err := verifyBytes(0, log)
		whole, sequence := referenceStrict(log)
		if whole != (err == nil) {
			t.Fatalf("the reference reading finds the log whole: %v, and verify returned %v", whole, err)
		}
		if err == nil && (summary.Sequence != sequence || summary.Size != int64(len(log)) || summary.SHA256 != sha256.Sum256(log)) {
			t.Fatalf("verify returned %v and the reference reading gives sequence %d", summary, sequence)
		}
	})
}
