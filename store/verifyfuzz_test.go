package store

import (
	"crypto/sha256"
	"slices"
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

// FuzzBackupMutatedLog gives a backup the valid log under the changes of mutatedLog. The backup must fail
// exactly when the log is damaged, and otherwise leave one file that verifies and holds a prefix of the valid
// log's records.
func FuzzBackupMutatedLog(f *testing.F) {
	// This truncation removes the last marker, so the log ends in a commit that awaits its marker.
	bytesWithoutMarker := len(validLog()) - headerBytes
	f.Add([]byte{1, byte(bytesWithoutMarker >> 8), byte(bytesWithoutMarker), 0})
	f.Add([]byte{0, 0, 40, 3})
	f.Add([]byte{1, 0, 99, 0})
	f.Add([]byte{2, 0, 3, 3, 3, 0, 1, 5, 4, 0, 2, 0})
	f.Fuzz(func(t *testing.T, script []byte) {
		log, description, models := mutatedLog(script)
		_, _, tail := referenceReplay(log)
		summary, files, err := backedUp(0, log)
		if (err == nil) != tail {
			t.Fatalf("after [%s] the log is undamaged: %v, and the backup returned %v", description, tail, err)
		}
		if err != nil {
			if len(files) > 0 {
				t.Fatalf("after [%s] the backup failed with %v and left %d files", description, err, len(files))
			}
			return
		}
		if verified, err := verifyOn(newMemoryFileSystem(files), "b"); err != nil || verified != summary {
			t.Fatalf("after [%s] the backup is %v and its file verifies as %v, %v", description, summary, verified, err)
		}
		restored, err := openGuarded(newMemoryFileSystem(files), "b")
		if err != nil {
			t.Fatalf("after [%s] the backup does not open: %v", description, err)
		}
		if found, err := contents(restored); err != nil || !slices.ContainsFunc(models, equalTo(found)) {
			t.Fatalf("after [%s] the backup holds %s, %v, which no prefix of the valid log holds", description, short(found), err)
		}
	})
}
