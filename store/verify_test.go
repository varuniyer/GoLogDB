package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

// referenceStrict applies the strict rule to a log of segment 0 by the reference reading of the format, in
// code apart from verifyOn. A log is whole when no byte follows its last record, no damage precedes
// it, and its last record is a marker. It returns the sequence number of the last commit.
func referenceStrict(log []byte) (whole bool, sequence uint64) {
	_, ends, tail := referenceReplay(log)
	last := len(ends) - 1
	for i := 1; i <= last; i++ {
		if ends[i]-ends[i-1] > headerBytes {
			sequence = binary.BigEndian.Uint64(log[ends[i-1]+headerBytes:])
		}
	}
	return tail && ends[last] == len(log) && (last == 0 || ends[last]-ends[last-1] == headerBytes), sequence
}

func verifyFiles(files map[string][]byte) (Summary, error) {
	return verifyOn(newMemoryFileSystem(files), "d", treeName)
}

// treeThenLog returns the bytes that verify sums for the files of withLog(log).
func treeThenLog(log []byte) []byte { return append(bytes.Clone(emptyTree()), log...) }

func verifyBytes(log []byte) (Summary, error) { return verifyFiles(withLog(log)) }

// TestVerifyAcceptsEachWholeLog requires a summary with the last commit's sequence number and the size and
// SHA-256 of the tree followed by the log, for a log of no bytes, one commit, and a workload.
func TestVerifyAcceptsEachWholeLog(t *testing.T) {
	valid := validLog()
	_, firstEnds, _ := referenceReplay(valid)
	for name, log := range map[string][]byte{"no bytes": nil, "one commit": valid[:firstEnds[2]], "a workload": valid} {
		t.Run(name, func(t *testing.T) {
			summary, err := verifyBytes(log)
			if err != nil {
				t.Fatal(err)
			}
			whole, sequence := referenceStrict(log)
			if !whole || summary.Sequence != sequence {
				t.Errorf("the summary has sequence %d and the reference reading %d, whole %v", summary.Sequence, sequence, whole)
			}
			both := treeThenLog(log)
			if summary.Size != int64(len(both)) || summary.SHA256 != sha256.Sum256(both) {
				t.Errorf("the summary is %v", summary)
			}
		})
	}
}

// TestVerifyRefusesALogThatDoesNotEndAtAMarker gives verify each way that a log can end other than at a marker.
func TestVerifyRefusesALogThatDoesNotEndAtAMarker(t *testing.T) {
	valid := validLog()
	_, ends, _ := referenceReplay(valid)
	last := len(ends) - 1
	commit := valid[ends[last-2]:ends[last-1]]
	for name, log := range map[string][]byte{
		"a commit without its marker":             valid[:ends[last-1]],
		"a partially written marker":              valid[:ends[last]-1],
		"a partially written commit":              append(bytes.Clone(valid[:ends[last]]), commit[:len(commit)/2]...),
		"a header alone":                          append(bytes.Clone(valid[:ends[last]]), commit[:headerBytes]...),
		"zeros after the marker":                  append(bytes.Clone(valid), make([]byte, 40)...),
		"a byte after the marker":                 append(bytes.Clone(valid), 1),
		"a commit and a partially written marker": append(bytes.Clone(valid[:ends[last-1]]), valid[ends[last-1]:ends[last]-3]...),
		"a header that states 4 GiB":              {0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 1, 2, 3, 4, 5},
	} {
		t.Run(name, func(t *testing.T) {
			if summary, err := verifyBytes(log); err == nil {
				t.Fatalf("verify accepted the log with the summary %v", summary)
			}
		})
	}
}

// TestVerifyRefusesEveryFlippedBit flips each bit of the header of every record and marker of a valid
// log, and the first bit of each payload, and requires that verify refuse the log as the reference does.
func TestVerifyRefusesEveryFlippedBit(t *testing.T) {
	valid := validLog()
	_, ends, _ := referenceReplay(valid)
	logs := 0
	for entry := 0; entry < len(ends)-1; entry++ {
		for bit := 0; bit <= headerBytes*8 && ends[entry]+bit/8 < ends[entry+1]; bit++ {
			damaged := bytes.Clone(valid)
			damaged[ends[entry]+bit/8] ^= 1 << (bit % 8)
			logs++
			if whole, _ := referenceStrict(damaged); whole {
				t.Fatalf("bit %d of entry %d: the reference reading accepts a damaged log", bit, entry)
			}
			if _, err := verifyBytes(damaged); err == nil {
				t.Fatalf("bit %d of entry %d flipped, and verify accepted the log", bit, entry)
			}
		}
	}
	t.Logf("Verify refused each of %d logs with one flipped bit.", logs)
}

// TestVerifyNeedsEverySegmentAfterTheCheckpoint gives verify directories that lack the tree or a segment, hold
// a misnamed segment, or hold a log of another history.
func TestVerifyNeedsEverySegmentAfterTheCheckpoint(t *testing.T) {
	valid := validLog()
	for name, files := range map[string]map[string][]byte{
		"a gap":          {treeName: emptyTree(), "00000000.log": valid, "00000002.log": nil},
		"no segment":     {treeName: emptyTree(), "readme": valid},
		"a bad name":     {treeName: emptyTree(), "1.log": valid},
		"no tree":        {"00000000.log": valid},
		"a second chain": {treeName: emptyTree(), "00000000.log": valid, "00000001.log": valid},
	} {
		if summary, err := verifyFiles(files); err == nil {
			t.Errorf("%s: verify returned the summary %v", name, summary)
		}
	}
	files := withLog(valid)
	files["00000000.log.tmp"], files["notes"] = []byte{1}, []byte{2}
	if _, err := verifyFiles(files); err != nil {
		t.Errorf("verify refused a directory with other files beside the store: %v", err)
	}
}
