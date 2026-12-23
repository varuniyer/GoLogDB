package store

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"hash/crc32"
	"io"
	"maps"
	"runtime"
	"sync"
	"testing"
)

// referenceReplay reads a log by the format's rules, in code apart from the store's replay. It returns
// the model after each valid record and marker, the offset after each, and whether the bytes after
// the last one are nothing or a commit that a power cut interrupted, which the store truncates.
func referenceReplay(log []byte) (models []map[string]string, ends []int, tail bool) {
	model := map[string]string{}
	models, ends = append(models, maps.Clone(model)), append(ends, 0)
	chainedChecksum := uint32(0)
	at := 0
	for {
		if len(log)-at < 12 {
			return models, ends, true
		}
		length := binary.BigEndian.Uint32(log[at:])
		if binary.BigEndian.Uint32(log[at+4:]) != ^length {
			// A header that fails its complement check is a partially written one when only zeros follow it.
			return models, ends, len(bytes.Trim(log[at+12:], "\x00")) == 0
		}
		end := at + 12 + int(length)
		if end > len(log) {
			return models, ends, true
		}
		payload := log[at+12 : end]
		checksum := crc32.Update(chainedChecksum, castagnoli, payload)
		next := maps.Clone(model)
		if checksum != binary.BigEndian.Uint32(log[at+8:]) || !referenceApply(next, payload) {
			return models, ends, len(bytes.Trim(log[end:], "\x00")) == 0
		}
		model, chainedChecksum, at = next, checksum, end
		models, ends = append(models, model), append(ends, at)
	}
}

// referenceApply applies one payload's changes and reports whether the payload is well formed. A marker has
// no payload. Each change starts with 0 for a put, 1 for a delete, or 2 for a compressed put, keeps its lengths
// inside the payload, and verifies a put's checksum. A compressed put's value is the inflation of its stored bytes under its dictionary.
func referenceApply(model map[string]string, payload []byte) bool {
	if len(payload) == 0 {
		return true
	}
	if len(payload) < 8 {
		return false
	}
	payload = payload[8:]
	field := func() ([]byte, bool) {
		if len(payload) < 4 {
			return nil, false
		}
		length := int(binary.BigEndian.Uint32(payload))
		if length > len(payload)-4 {
			return nil, false
		}
		content := payload[4 : 4+length]
		payload = payload[4+length:]
		return content, true
	}
	for len(payload) > 0 {
		tag := payload[0]
		payload = payload[1:]
		key, whole := field()
		if !whole || tag > 2 {
			return false
		}
		if tag == 1 {
			delete(model, string(key))
			continue
		}
		if len(payload) < 8 {
			return false
		}
		covered := append(bytes.Clone(key), payload[:8]...)
		payload = payload[8:]
		value, whole := field()
		if !whole || len(payload) < 4 || crc32.Checksum(append(covered, value...), castagnoli) != binary.BigEndian.Uint32(payload) {
			return false
		}
		payload = payload[4:]
		if tag == 2 {
			if len(value) < 4 {
				return false
			}
			var dictionary []byte
			if number := binary.BigEndian.Uint32(value); number != 0 {
				held, found := model["\x00"+string(value[:4])]
				if !found {
					return false
				}
				dictionary = []byte(held)
			}
			inflated, err := io.ReadAll(io.LimitReader(flate.NewReaderDict(bytes.NewReader(value[4:]), dictionary), 64<<20+1))
			if err != nil || len(inflated) > 64<<20 {
				return false
			}
			value = inflated
		}
		model[string(key)] = string(value)
	}
	return true
}

// validLog returns the log that the store writes for a workload without compactions.
var validLog = sync.OnceValue(func() []byte {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		panic(err)
	}
	if err := store.SetCompression(20, 5); err != nil {
		panic(err)
	}
	dictionary := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog "), 40)
	if err := store.Update(func(transaction *Transaction) error { transaction.Put([]byte("early"), dictionary); return nil }); err != nil {
		panic(err)
	}
	if err := store.Update(func(transaction *Transaction) error { return transaction.SetCompressionDictionary(1, dictionary) }); err != nil {
		panic(err)
	}
	defer func(slack int64) { compactionMinimumExtraBytes = slack }(compactionMinimumExtraBytes)
	compactionMinimumExtraBytes = 1 << 40
	for _, workloadStep := range workload(7) {
		if workloadStep.name == "commit" {
			if err := commitStep(store, workloadStep); err != nil && err != errCondition {
				panic(err)
			}
		}
	}
	return memory.volatile()["00000000.log"]
})

// replayed opens the store on one log and checks it against the reference. It requires an allocation
// near the log's size, an error exactly when the reference finds damage, and otherwise the contents
// of the valid records.
func replayed(t *testing.T, log []byte) (map[string]string, error) {
	models, _, tail := referenceReplay(log)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	store, err := openOn(newMemoryFileSystem(map[string][]byte{"00000000.log": log}), "d")
	runtime.ReadMemStats(&after)
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64<<20+16*uint64(len(log)) {
		t.Fatalf("open allocated %d bytes for a log of %d bytes", allocated, len(log))
	}
	if err != nil {
		if tail {
			t.Fatalf("open returned %v for a log that is whole after its %d valid records", err, len(models)-1)
		}
		return nil, err
	}
	if !tail {
		t.Fatalf("open accepted a log that is damaged after %d valid records", len(models)-1)
	}
	found, err := contents(store)
	if err != nil {
		t.Fatalf("read after open: %v", err)
	}
	if expected := models[len(models)-1]; !maps.Equal(found, expected) {
		t.Fatalf("the store holds %s and the %d records that verify hold %s", short(found), len(models)-1, short(expected))
	}
	return found, nil
}

// FuzzReplay gives the store arbitrary bytes as its log.
func FuzzReplay(f *testing.F) {
	valid := validLog()
	f.Add(valid)
	f.Add(valid[:len(valid)/2])
	f.Add([]byte{})
	f.Add(make([]byte, 64))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 1, 2, 3, 4, 5})
	f.Add(append([]byte{0x7f, 0xff, 0xff, 0xff, 0x80, 0, 0, 0}, valid[8:200]...))
	f.Fuzz(func(t *testing.T, log []byte) { replayed(t, log) })
}

// TestHugeLength gives the store a header that states a payload of 4 GiB less one byte.
func TestHugeLength(t *testing.T) {
	replayed(t, []byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 5, 6, 7, 8, 9, 10, 11})
}

// TestWorkloadLogHoldsRawAndCompressedPuts requires both put types in the log that the fuzz targets start from, and
// compressed puts under the dictionary that the log stores first.
func TestWorkloadLogHoldsRawAndCompressedPuts(t *testing.T) {
	log := validLog()
	raw, compressed, named, unnamed := 0, 0, 0, 0
	_, err := readRecords(bytes.NewReader(log), 0, 0, int64(len(log)), func(record logRecord) error {
		for _, currentChange := range record.changes {
			switch {
			case currentChange.isDelete:
			case currentChange.storedBytes != nil:
				compressed++
				if binary.BigEndian.Uint32(currentChange.storedBytes) == 1 {
					named++
				} else {
					unnamed++
				}
			default:
				raw++
			}
		}
		return nil
	})
	if err != nil || raw == 0 || named == 0 || unnamed == 0 {
		t.Errorf("the log holds %d raw puts, %d compressed puts, and %d under the dictionary, and %d under none, %v", raw, compressed, named, unnamed, err)
	}
}
