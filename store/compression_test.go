package store

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

// compressible returns n bytes of repetitive text, which deflate shrinks at every level.
func compressible(n int) []byte {
	return bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog "), n/44+1)[:n]
}

// compressedStore returns an empty store on memory whose commits compress values of at least minimum bytes.
func compressedStore(t testing.TB, minimum, level int) (*Store, *memoryFileSystem) {
	t.Helper()
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetCompression(minimum, level); err != nil {
		t.Fatal(err)
	}
	return store, memory
}

func put(t testing.TB, store *Store, key string, value []byte) {
	t.Helper()
	if err := store.Update(func(transaction *Transaction) error { transaction.Put([]byte(key), value); return nil }); err != nil {
		t.Fatal(err)
	}
}

func getFrom(store *Store, key string) (value []byte, version uint64, found bool, err error) {
	err = store.View(func(reader Reader) (err error) {
		value, version, found, err = reader.Get([]byte(key))
		return err
	})
	return value, version, found, err
}

func compressedOf(store *Store, key string) bool {
	currentNode, found := store.keys.find(key)
	if !found {
		return false
	}
	return currentNode.isCompressed
}

func TestSetCompressionRefusesBadSettings(t *testing.T) {
	store, _ := compressedStore(t, 256, 5)
	for _, bad := range [][2]int{{-1, 5}, {256, 0}, {256, 10}, {256, -2}} {
		if err := store.SetCompression(bad[0], bad[1]); err == nil {
			t.Errorf("SetCompression(%d, %d) returned no error", bad[0], bad[1])
		}
	}
}

// TestCompressedRoundTrip puts values around the threshold and at the largest size, reads them back, and reopens
// the store to read them again.
func TestCompressedRoundTrip(t *testing.T) {
	store, memory := compressedStore(t, 256, 5)
	sizes := []int{0, 1, 255, 256, 257, 1000, 100000, maxValueBytes, maxValueBytes + 1}
	for _, size := range sizes {
		put(t, store, fmt.Sprint("k", size), compressible(size))
	}
	for _, size := range sizes {
		expected := size >= 256 && size <= maxValueBytes
		if got := compressedOf(store, fmt.Sprint("k", size)); got != expected {
			t.Errorf("a value of %d bytes is stored compressed: %v, and the threshold and maximum say %v", size, got, expected)
		}
	}
	check := func(store *Store, when string) {
		store.View(func(reader Reader) error {
			for _, size := range sizes {
				value, _, found, err := reader.Get([]byte(fmt.Sprint("k", size)))
				if err != nil || !found || !bytes.Equal(value, compressible(size)) {
					t.Errorf("%s: a value of %d bytes read back as %d bytes, found %v, %v", when, size, len(value), found, err)
				}
			}
			return nil
		})
	}
	check(store, "before a reopen")
	if err := store.Compact(); err != nil {
		t.Fatal(err)
	}
	check(store, "after a compaction")
	reopened, err := openOn(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		t.Fatal(err)
	}
	check(reopened, "after a reopen")
	if !compressedOf(reopened, "k100000") {
		t.Error("a reopened store forgot that a value is compressed")
	}
	if size := len(memory.volatile()["00000001.log"]); size > 2*maxValueBytes+1<<20 {
		t.Errorf("the compacted log holds %d bytes", size)
	}
}

func TestIncompressibleValueStaysRaw(t *testing.T) {
	store, memory := compressedStore(t, 16, 9)
	random := rand.New(rand.NewPCG(1, 2))
	value := make([]byte, 1000)
	for i := range value {
		value[i] = byte(random.IntN(256))
	}
	put(t, store, "random", value)
	if compressedOf(store, "random") {
		t.Error("a value that deflate cannot shrink was stored compressed")
	}
	if !bytes.Contains(memory.volatile()["00000000.log"], value) {
		t.Error("the log lacks the raw bytes of an incompressible value")
	}
	requireGet(t, store, "random", string(value), 1)
}

func TestEveryLevelRoundTrips(t *testing.T) {
	for level := flate.BestSpeed; level <= flate.BestCompression; level++ {
		store, _ := compressedStore(t, 1, level)
		value := compressible(5000)
		put(t, store, "a", value)
		if !compressedOf(store, "a") {
			t.Errorf("level %d left a compressible value raw", level)
		}
		requireGet(t, store, "a", string(value), 1)
	}
}

// TestUncompressingStoreReadsCompressedValues opens a compressed log with a store on default settings.
func TestUncompressingStoreReadsCompressedValues(t *testing.T) {
	store, memory := compressedStore(t, 1, 5)
	put(t, store, "a", compressible(3000))
	plain, err := openOn(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		t.Fatal(err)
	}
	requireGet(t, plain, "a", string(compressible(3000)), 1)
	put(t, plain, "b", compressible(3000))
	if compressedOf(plain, "b") {
		t.Error("a store on default settings compressed a value")
	}
}

func TestTransactionReadsItsOwnPutBeforeCompression(t *testing.T) {
	store, _ := compressedStore(t, 1, 5)
	value := compressible(2000)
	err := store.Update(func(transaction *Transaction) error {
		transaction.Put([]byte("a"), value)
		got, _, found, err := transaction.Get([]byte("a"))
		if err != nil || !found || !bytes.Equal(got, value) {
			t.Errorf("a transaction read %d bytes of its own put, %v, %v", len(got), found, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestValueConditionOnCompressedKey checks a value condition against a compressed key, whose stored length differs
// from the value's.
func TestValueConditionOnCompressedKey(t *testing.T) {
	store, _ := compressedStore(t, 1, 5)
	value := compressible(2000)
	put(t, store, "a", value)
	put(t, store, "raw", []byte("x"))
	try := func(key string, held []byte) (applied bool) {
		err := store.Update(func(transaction *Transaction) (err error) {
			applied, err = transaction.Batch([]Condition{{Key: []byte(key), OnValue: true, Value: held}}, func() error { return nil })
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return applied
	}
	if !try("a", value) || try("a", value[1:]) || try("a", append(bytes.Clone(value), 'x')) || !try("raw", []byte("x")) || try("raw", []byte("y")) {
		t.Error("a value condition disagrees with the stored values")
	}
}

// TestCompressedValueBitFlips flips each bit of one compressed value in turn. A get must return only an error each time,
// and the neighbors must still read.
func TestCompressedValueBitFlips(t *testing.T) {
	store, memory := compressedStore(t, 1, 5)
	value := compressible(1500)
	put(t, store, "a", []byte("neighbor"))
	put(t, store, "b", value)
	put(t, store, "c", []byte("neighbor"))
	currentNode, _ := store.keys.find("b")
	if !currentNode.isCompressed {
		t.Fatal("the value was stored raw")
	}
	for offset := currentNode.offset; offset < currentNode.offset+int64(currentNode.length)+4; offset++ {
		for bit := range 8 {
			memory.mutex.Lock()
			memory.names["00000000.log"].data[offset] ^= 1 << bit
			memory.mutex.Unlock()
			got, _, _, err := getFrom(store, "b")
			if err == nil || !strings.Contains(err.Error(), "damaged") {
				t.Fatalf("flipping bit %d of byte %d of the stored value gave %d bytes and the error %v", bit, offset-currentNode.offset, len(got), err)
			}
			memory.mutex.Lock()
			memory.names["00000000.log"].data[offset] ^= 1 << bit
			memory.mutex.Unlock()
		}
	}
	requireGet(t, store, "b", string(value), 2)
	requireGet(t, store, "a", "neighbor", 1)
	requireGet(t, store, "c", "neighbor", 3)
}

// logWithStoredValue returns a log of one commit that holds a compressed put of the given stored bytes under the key "a".
func logWithStoredValue(stored []byte) []byte {
	record, _ := encodeRecord(1, []change{{key: "a", storedBytes: stored, version: 1}}, 0)
	return append(record, encodeMarker(binary.BigEndian.Uint32(record[8:]))...)
}

// storedFrom returns the compressed put's stored bytes of a value.
func storedFrom(value []byte) []byte {
	var out bytes.Buffer
	out.Write([]byte{0, 0, 0, 0})
	flateWriter, _ := flate.NewWriter(&out, flate.BestCompression)
	flateWriter.Write(value)
	flateWriter.Close()
	return out.Bytes()
}

// TestInflationBeyondTheLargestValueIsDamage stores a deflate stream whose output is one byte past the largest value.
// A get must refuse it without holding the whole output.
func TestInflationBeyondTheLargestValueIsDamage(t *testing.T) {
	for size, refused := range map[int]bool{maxValueBytes: false, maxValueBytes + 1: true} {
		store, err := openOn(newMemoryFileSystem(map[string][]byte{"00000000.log": logWithStoredValue(storedFrom(make([]byte, size)))}), "d")
		if err != nil {
			t.Fatal(err)
		}
		value, _, found, err := getFrom(store, "a")
		if !found || (err != nil) != refused || (err == nil) != (len(value) == size) {
			t.Errorf("a stream that inflates to %d bytes gave %d bytes, %v", size, len(value), err)
		}
	}
}

func TestDeflateStreamErrorsAreDamage(t *testing.T) {
	for name, stored := range map[string][]byte{
		"truncated":    storedFrom(compressible(2000))[:20],
		"not a stream": {0, 0, 0, 0, 0xff, 0xff, 0xff},
		"empty":        {0, 0, 0, 0},
	} {
		store, err := openOn(newMemoryFileSystem(map[string][]byte{"00000000.log": logWithStoredValue(stored)}), "d")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if value, _, _, err := getFrom(store, "a"); err == nil {
			t.Errorf("%s: a get returned %d bytes and no error", name, len(value))
		}
	}
}

func TestOpenRefusesACompressedPutWithoutAHeader(t *testing.T) {
	if _, err := openOn(newMemoryFileSystem(map[string][]byte{"00000000.log": logWithStoredValue([]byte{0, 0})}), "d"); err == nil {
		t.Error("open accepted a compressed put whose stored bytes are shorter than the header")
	}
}

func TestOpenRefusesACompressedPutWithADictionaryNumber(t *testing.T) {
	stored := storedFrom(compressible(500))
	stored[3] = 1
	if _, err := openOn(newMemoryFileSystem(map[string][]byte{"00000000.log": logWithStoredValue(stored)}), "d"); err == nil {
		t.Error("open accepted a compressed put whose header names a dictionary")
	}
}
