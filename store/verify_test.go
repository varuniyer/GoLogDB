package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

// referenceStrict applies the strict rule to a log of segment 0 by the reference reading of the format, in
// code apart from verifyFile. A log is whole when no byte follows its last record, no damage precedes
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

// compactedLog returns the number and the bytes of the one segment that a workload with compactions leaves.
func compactedLog(t *testing.T) (uint32, []byte) {
	memory := newMemoryFileSystem(nil)
	runClean(t, memory, memory, workload(1))
	for name, data := range memory.volatile() {
		var segment uint32
		if _, err := fmt.Sscanf(name, "%08d.log", &segment); err == nil {
			return segment, data
		}
	}
	t.Fatal("the workload left no segment")
	return 0, nil
}

func verifyBytes(segment uint32, log []byte) (SegmentSummary, error) {
	return verifyOn(newMemoryFileSystem(map[string][]byte{fmt.Sprintf("%08d.log", segment): log}), "d")
}

// TestVerifyAcceptsEachWholeLog requires a summary with the segment's number, the last commit's sequence
// number, the size, and the SHA-256 of the file, for a log of no bytes, one commit, a workload, and a compaction's segment.
func TestVerifyAcceptsEachWholeLog(t *testing.T) {
	valid := validLog()
	_, firstEnds, _ := referenceReplay(valid)
	compactedSegment, compacted := compactedLog(t)
	if compactedSegment == 0 {
		t.Fatal("the workload's compactions left segment 0")
	}
	for name, test := range map[string]struct {
		segment uint32
		log     []byte
	}{
		"no bytes":               {0, nil},
		"one commit":             {0, valid[:firstEnds[2]]},
		"a workload":             {0, valid},
		"a compaction's segment": {compactedSegment, compacted},
	} {
		t.Run(name, func(t *testing.T) {
			summary, err := verifyBytes(test.segment, test.log)
			if err != nil {
				t.Fatal(err)
			}
			whole, sequence := referenceStrict(test.log)
			if test.segment == 0 && !whole {
				t.Fatal("the reference reading finds the log not whole")
			}
			if test.segment == 0 && summary.Sequence != sequence {
				t.Errorf("the summary has sequence %d and the reference reading %d", summary.Sequence, sequence)
			}
			if summary.Segment != test.segment || summary.Size != int64(len(test.log)) || summary.SHA256 != sha256.Sum256(test.log) {
				t.Errorf("the summary is %v", summary)
			}
			if name == "a compaction's segment" {
				store, err := openOn(newMemoryFileSystem(map[string][]byte{fmt.Sprintf("%08d.log", test.segment): test.log}), "d")
				if err != nil || store.sequence != summary.Sequence {
					t.Errorf("an open gives the sequence %d, %v and the summary has %d", store.sequence, err, summary.Sequence)
				}
			}
		})
	}
}

// TestVerifyRefusesALogThatDoesNotEndAtAMarker gives verify each way that a log can end other than at a
// marker, and a log of another segment's number.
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
		"the log of another segment":              valid,
		"a header that states 4 GiB":              {0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 1, 2, 3, 4, 5},
	} {
		t.Run(name, func(t *testing.T) {
			segment := uint32(0)
			if name == "the log of another segment" {
				segment = 3
			}
			if summary, err := verifyBytes(segment, log); err == nil {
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
			if _, err := verifyBytes(0, damaged); err == nil {
				t.Fatalf("bit %d of entry %d flipped, and verify accepted the log", bit, entry)
			}
		}
	}
	t.Logf("Verify refused each of %d logs with one flipped bit.", logs)
}

// TestVerifyRefusesADamagedValue flips a bit inside each put's value, which only the value's checksum covers
// once the record's checksum is made again.
func TestVerifyRefusesADamagedValue(t *testing.T) {
	encoded, _ := encodeRecord(1, []change{{key: "k", value: []byte("value"), version: 1}}, 0)
	encoded[bytes.Index(encoded, []byte("value"))] ^= 1
	chainedChecksum := binary.BigEndian.Uint32(writeHeader(encoded, 0)[8:])
	log := append(encoded, encodeMarker(chainedChecksum)...)
	if summary, err := verifyBytes(0, log); err == nil || !strings.Contains(err.Error(), "damaged") {
		t.Fatalf("verify returned %v, %v for a put whose value checksum fails", summary, err)
	}
}

// TestVerifyTakesOneSegment gives verify directories that hold two segments, none, and a name that states no number.
func TestVerifyTakesOneSegment(t *testing.T) {
	valid := validLog()
	for name, files := range map[string]map[string][]byte{
		"two segments": {"00000000.log": valid, "00000001.log": valid},
		"none":         {"readme": valid},
		"a bad name":   {"1.log": valid},
	} {
		if summary, err := verifyOn(newMemoryFileSystem(files), "d"); err == nil {
			t.Errorf("%s: verify returned the summary %v", name, summary)
		}
	}
	if _, err := verifyOn(newMemoryFileSystem(map[string][]byte{"00000000.log": valid, "00000000.log.tmp": {1}, "notes": {2}}), "d"); err != nil {
		t.Errorf("verify refused a directory with a temporary file and another file beside the segment: %v", err)
	}
}
