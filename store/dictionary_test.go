package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// jsonLike returns n bytes of one JSON-like record layout with the number i in each field, so values of
// different i resemble each other.
func jsonLike(i, n int) []byte {
	record := fmt.Sprintf(`{"id":%d,"status":"active","owner":"user%d@example.org","labels":["alpha","beta","gamma"],"note":"measurement %d finished"},`, i, i%7, i)
	return bytes.Repeat([]byte(record), n/len(record)+1)[:n]
}

func setDictionary(t testing.TB, store *Store, number uint32, dictionary []byte) error {
	t.Helper()
	return store.Update(func(transaction *Transaction) error { return transaction.SetCompressionDictionary(number, dictionary) })
}

// headerOf returns the dictionary number that a stored value names.
func headerOf(t testing.TB, store *Store, key string) uint32 {
	t.Helper()
	currentNode, found := store.keys.find(key)
	if !found || !currentNode.isCompressed {
		t.Fatalf("%q is not a compressed value", key)
	}
	stored, err := store.appendStored(nil, currentNode)
	if err != nil {
		t.Fatal(err)
	}
	return binary.BigEndian.Uint32(stored)
}

func TestADictionaryShrinksTheValuesThatFollowIt(t *testing.T) {
	store, memory := compressedStore(t, 64, 5)
	sample := jsonLike(1, 300)
	put(t, store, "before", sample)
	if err := setDictionary(t, store, 4, jsonLike(2, 5000)); err != nil {
		t.Fatal(err)
	}
	put(t, store, "after", sample)
	if headerOf(t, store, "before") != 0 || headerOf(t, store, "after") != 4 {
		t.Errorf("the values name the dictionaries %d and %d", headerOf(t, store, "before"), headerOf(t, store, "after"))
	}
	before, _ := store.keys.find("before")
	after, _ := store.keys.find("after")
	if after.length >= before.length {
		t.Errorf("a value of %d bytes stores %d bytes without the dictionary and %d with it", len(sample), before.length, after.length)
	}
	check := func(store *Store, when string) {
		requireGet(t, store, "before", string(sample), 1)
		requireGet(t, store, "after", string(sample), 3)
		if t.Failed() {
			t.Fatalf("%s: a read failed", when)
		}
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
	follower, err := openOn(newMemoryFileSystem(nil), "f")
	if err != nil {
		t.Fatal(err)
	}
	if err := pull(store, follower, 4096); err != nil {
		t.Fatal(err)
	}
	check(follower, "on a follower")
}

func TestACommitUsesTheHighestDictionaryOfTheCommitsBeforeIt(t *testing.T) {
	store, _ := compressedStore(t, 64, 5)
	for _, number := range []uint32{2, 9} {
		if err := setDictionary(t, store, number, jsonLike(int(number), 3000)); err != nil {
			t.Fatal(err)
		}
		put(t, store, fmt.Sprint("value", number), jsonLike(5, 400))
	}
	for number, key := range map[uint32]string{2: "value2", 9: "value9"} {
		if got := headerOf(t, store, key); got != number {
			t.Errorf("%s names the dictionary %d, not %d", key, got, number)
		}
		requireGet(t, store, key, string(jsonLike(5, 400)), store.keys.mustFind(key).version)
	}
	err := store.Update(func(transaction *Transaction) error {
		if err := transaction.SetCompressionDictionary(12, jsonLike(1, 3000)); err != nil {
			return err
		}
		transaction.Put([]byte("same"), jsonLike(5, 400))
		return nil
	})
	if err != nil || headerOf(t, store, "same") != 9 {
		t.Errorf("a value in the commit of dictionary 12 names the dictionary %d, %v", headerOf(t, store, "same"), err)
	}
}

func (keyIndex *index) mustFind(key string) *node {
	found, _ := keyIndex.find(key)
	return found
}

func TestSetCompressionDictionaryRefusesWhatItCannotStore(t *testing.T) {
	store, _ := compressedStore(t, 64, 5)
	if err := setDictionary(t, store, 5, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	for name, attempt := range map[string]func(*Transaction) error{
		"number 0": func(transaction *Transaction) error { return transaction.SetCompressionDictionary(0, []byte("abc")) },
		"no bytes": func(transaction *Transaction) error { return transaction.SetCompressionDictionary(6, nil) },
		"over 32 KiB": func(transaction *Transaction) error {
			return transaction.SetCompressionDictionary(6, make([]byte, 32<<10+1))
		},
		"the stored number": func(transaction *Transaction) error { return transaction.SetCompressionDictionary(5, []byte("abc")) },
		"a lower number":    func(transaction *Transaction) error { return transaction.SetCompressionDictionary(4, []byte("abc")) },
		"two in a commit": func(transaction *Transaction) error {
			return errors.Join(transaction.SetCompressionDictionary(8, []byte("abc")), transaction.SetCompressionDictionary(7, []byte("abc")))
		},
	} {
		if err := store.Update(attempt); !errors.Is(err, ErrDictionary) {
			t.Errorf("%s: the commit returned %v", name, err)
		}
	}
	if err := setDictionary(t, store, 6, make([]byte, 32<<10)); err != nil {
		t.Errorf("a dictionary of 32 KiB returned %v", err)
	}
	if got := store.highestDictionary(); got != 6 {
		t.Errorf("the highest dictionary is %d", got)
	}
}

func TestDictionaryValuesStayRaw(t *testing.T) {
	store, _ := compressedStore(t, 1, 5)
	if err := setDictionary(t, store, 1, jsonLike(1, 4000)); err != nil {
		t.Fatal(err)
	}
	if compressedOf(store, dictionaryKey(1)) {
		t.Error("a dictionary was stored compressed")
	}
}

// TestOpenRefusesAValueWhoseDictionaryIsAbsent opens a log whose compressed put names the dictionary 7.
func TestOpenRefusesAValueWhoseDictionaryIsAbsent(t *testing.T) {
	stored := storedFrom(compressible(500))
	stored[3] = 7
	_, err := openOn(newMemoryFileSystem(map[string][]byte{"00000000.log": logWithStoredValue(stored)}), "d")
	if err == nil || !strings.Contains(err.Error(), "damaged") || !strings.Contains(err.Error(), "dictionary 7") {
		t.Errorf("open returned %v", err)
	}
}

// TestDamagedDictionaryFailsEveryValueThatNamesIt opens a store, flips one bit of a stored dictionary under it, and
// reads a value that names the dictionary, for each bit in turn. The read must return an error.
func TestDamagedDictionaryFailsEveryValueThatNamesIt(t *testing.T) {
	store, memory := compressedStore(t, 64, 5)
	if err := setDictionary(t, store, 1, jsonLike(1, 200)); err != nil {
		t.Fatal(err)
	}
	put(t, store, "a", jsonLike(3, 500))
	currentNode := store.keys.mustFind(dictionaryKey(1))
	for offset := currentNode.offset; offset < currentNode.offset+int64(currentNode.length); offset++ {
		for bit := range 8 {
			damagedMemory := newMemoryFileSystem(memory.volatile())
			cold, err := openOn(damagedMemory, "d")
			if err != nil {
				t.Fatal(err)
			}
			damagedMemory.mutex.Lock()
			damagedMemory.names["00000000.log"].data[offset] ^= 1 << bit
			damagedMemory.mutex.Unlock()
			if value, _, _, err := getFrom(cold, "a"); err == nil {
				t.Fatalf("flipping bit %d of byte %d of the dictionary left a read that returned %d bytes", bit, offset-currentNode.offset, len(value))
			}
		}
	}
}
