package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"testing"
)

// mutatedLog applies up to four changes to the valid log, which the script chooses: a flipped bit, a
// truncation, a copied record, two records exchanged, or a record removed. It returns the log, a
// description of the changes, and the models after each prefix of the valid log's records.
func mutatedLog(script []byte) (log []byte, description string, models []map[string]string) {
	valid := validLog()
	models, ends, _ := referenceReplay(valid)
	var records [][]byte
	for i := 1; i < len(ends); i++ {
		records = append(records, valid[ends[i-1]:ends[i]])
	}
	var flips, lengths []int
	for n := 0; n < 4 && len(script) >= 4; n++ {
		operand, selector := int(binary.BigEndian.Uint16(script[1:])), int(script[3])
		switch script[0] % 5 {
		case 0:
			flips = append(flips, operand<<3|selector&7)
			description += fmt.Sprintf("flip bit %d of byte %d (modulo the length), ", selector&7, operand)
		case 1:
			lengths = append(lengths, operand)
			description += fmt.Sprintf("truncate to %d bytes (modulo the length), ", operand)
		case 2:
			i, j := operand%len(records), selector%(len(records)+1)
			records = append(records[:j:j], append([][]byte{records[i]}, records[j:]...)...)
			description += fmt.Sprintf("copy record %d to place %d, ", i, j)
		case 3:
			i, j := operand%len(records), selector%len(records)
			records[i], records[j] = records[j], records[i]
			description += fmt.Sprintf("exchange records %d and %d, ", i, j)
		case 4:
			i := operand % len(records)
			records = append(records[:i:i], records[i+1:]...)
			description += fmt.Sprintf("remove record %d, ", i)
		}
		script = script[4:]
	}
	log = bytes.Join(records, nil)
	for _, flip := range flips {
		if len(log) > 0 {
			log[(flip>>3)%len(log)] ^= 1 << (flip & 7)
		}
	}
	for _, length := range lengths {
		log = log[:length%(len(log)+1)]
	}
	return log, description, models
}

// FuzzMutatedLog gives the store the valid log under the changes of mutatedLog. The store must refuse the
// log or hold the contents after some prefix of the valid log's records.
func FuzzMutatedLog(f *testing.F) {
	f.Add([]byte{0, 0, 40, 3})
	f.Add([]byte{1, 0, 99, 0})
	f.Add([]byte{2, 0, 3, 3, 3, 0, 1, 5, 4, 0, 2, 0})
	f.Fuzz(func(t *testing.T, script []byte) {
		log, description, models := mutatedLog(script)
		found, err := replayed(t, log)
		if err == nil && !slices.ContainsFunc(models, equalTo(found)) {
			t.Fatalf("after [%s] the store opens and holds %s, which no prefix of the valid log holds", description, short(found))
		}
	})
}

// TestDamagedMiddle flips each bit of the header of every record and marker of a valid log in turn,
// and the first bit of each payload, which is bit headerBytes*8. The store must refuse each such
// log or hold every record.
func TestDamagedMiddle(t *testing.T) {
	valid := validLog()
	models, ends, _ := referenceReplay(valid)
	logs, refused, lost := 0, 0, 0
	for entry := 0; entry < len(ends)-1; entry++ {
		for bit := 0; bit <= headerBytes*8 && ends[entry]+bit/8 < ends[entry+1]; bit++ {
			damaged := bytes.Clone(valid)
			damaged[ends[entry]+bit/8] ^= 1 << (bit % 8)
			logs++
			store, err := openGuarded(newMemoryFileSystem(map[string][]byte{"00000000.log": damaged}), "d")
			if err != nil {
				refused++
				continue
			}
			if found, _ := contents(store); !maps.Equal(found, models[len(models)-1]) {
				if lost++; lost == 1 {
					t.Errorf("bit %d of entry %d of %d flipped: the store opens without an error and without every record", bit, entry, len(ends)-1)
				}
			}
		}
	}
	t.Logf("The log holds %d records and markers. Of %d damaged logs, the store refused %d and opened %d with an acknowledged record missing.", len(ends)-1, logs, refused, lost)
}

// TestAPartiallyWrittenRecordBeforeZeroBytesIsAnInterruptedCommit keeps the first bytes of each record and marker of a
// valid log, as a write that a power cut tore leaves them, and zeroes every byte after them. The store must open
// with the records before the partially written one, which a replica's single write of a marker and the commit after it can leave.
func TestAPartiallyWrittenRecordBeforeZeroBytesIsAnInterruptedCommit(t *testing.T) {
	valid := validLog()
	models, ends, _ := referenceReplay(valid)
	opened := 0
	for entry := 0; entry < len(ends)-1; entry++ {
		for kept := 0; kept < ends[entry+1]-ends[entry]; kept++ {
			partiallyWritten := make([]byte, len(valid))
			copy(partiallyWritten, valid[:ends[entry]+kept])
			store, err := openGuarded(newMemoryFileSystem(map[string][]byte{"00000000.log": partiallyWritten}), "d")
			if err != nil {
				t.Fatalf("with %d bytes of entry %d kept and zeros after them the store refuses to open: %v", kept, entry, err)
			}
			// An entry whose lost bytes are all zeros is whole again.
			held := models[entry]
			if bytes.Equal(partiallyWritten[:ends[entry+1]], valid[:ends[entry+1]]) {
				held = models[entry+1]
			}
			if found, _ := contents(store); !maps.Equal(found, held) {
				t.Fatalf("with %d bytes of entry %d kept the store holds %s, and the whole entries hold %s", kept, entry, short(found), short(held))
			}
			opened++
		}
	}
	t.Logf("The store opened %d logs that end in a partially written entry followed by zeros.", opened)
}
