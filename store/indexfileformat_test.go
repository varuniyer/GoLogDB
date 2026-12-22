package store

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
)

// randomIndex returns an index of keys with long shared prefixes, an empty key, and compressed and raw values, and the
// offsets that writeIndex must write for them.
func randomIndex(random *rand.Rand, count int) (*index, []int64) {
	keys := newIndex()
	var offsets []int64
	next := int64(headerBytes + 1)
	for i := range count {
		key := fmt.Sprintf("%s%05d", []string{"alpha/", "alpha/beta/", "z"}[random.IntN(3)], random.IntN(100000))
		if i == 0 {
			key = ""
		}
		length := uint32(random.IntN(5000))
		keys.set(key, next, length, 1+uint64(random.IntN(1000)), random.IntN(3) == 0)
		next += int64(length) + 4 + int64(random.IntN(40))
	}
	for currentNode := keys.head.next[0]; currentNode != nil; currentNode = currentNode.next[0] {
		offsets = append(offsets, currentNode.offset)
	}
	return &keys, offsets
}

func readBack(t *testing.T, written []byte, segment uint32, accept func(indexHeader) bool) *loadedIndex {
	t.Helper()
	opened, err := newMemoryFileSystem(map[string][]byte{"x": written}).OpenFile("x", os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	return readIndex(opened, segment, accept)
}

// TestIndexFileRoundTrip writes indexes of 0 to 20,000 keys through writeIndex, which splits the larger ones into
// several chunks, and reads each back into an index with the same nodes, count, and live bytes.
func TestIndexFileRoundTrip(t *testing.T) {
	random := rand.New(rand.NewPCG(5, 6))
	for _, count := range []int{0, 1, 2, 300, 20000} {
		keys, _ := randomIndex(random, count)
		deleted := newDeletedKeys()
		deleted.keys.set("gone", 0, 0, 9, false)
		deleted.queue = append(deleted.queue, deletion{"gone", 9})
		deleted.minimum = 4
		expectedHeader := indexHeaderOf(keys, deleted, 3, 1<<40, 0xabcdef, 5000)
		var written bytes.Buffer
		size, err := writeIndex(&written, 7, expectedHeader, keys, nil)
		if err != nil || size != int64(written.Len()) {
			t.Fatalf("%d keys: writeIndex returned %d bytes and %v for %d written", count, size, err, written.Len())
		}
		loaded := readBack(t, written.Bytes(), 7, func(read indexHeader) bool {
			return read.covered == expectedHeader.covered && read.chainedChecksum == expectedHeader.chainedChecksum && read.sequence == 5000 && read.firstSequence == 3 && read.minimum == 4 && len(read.deletions) == 0
		})
		if loaded == nil {
			t.Fatalf("%d keys: readIndex refused the file", count)
		}
		if loaded.keys.count != keys.count || loaded.keys.liveBytes != keys.liveBytes || loaded.size != size {
			t.Errorf("%d keys: count %d, live bytes %d, size %d, and the original has %d, %d, %d", count, loaded.keys.count, loaded.keys.liveBytes, loaded.size, keys.count, keys.liveBytes, size)
		}
		for firstNode, secondNode := keys.head, loaded.keys.head; firstNode != nil || secondNode != nil; firstNode, secondNode = firstNode.next[0], secondNode.next[0] {
			if firstNode == nil || secondNode == nil || firstNode.key != secondNode.key || firstNode.offset != secondNode.offset || firstNode.length != secondNode.length || firstNode.version != secondNode.version || firstNode.isCompressed != secondNode.isCompressed || (firstNode != keys.head && firstNode.previous.key != secondNode.previous.key) {
				t.Fatalf("%d keys: the nodes differ near %v and %v", count, firstNode, secondNode)
			}
		}
		if loaded.deleted.minimum != 4 || len(loaded.deleted.queue) != 1 {
			t.Errorf("%d keys: the deleted-key table holds %v with the minimum %d", count, loaded.deleted.queue, loaded.deleted.minimum)
		}
		if loaded.deleted.queue = nil; readBack(t, written.Bytes(), 8, func(indexHeader) bool { return true }) != nil {
			t.Errorf("%d keys: a file of segment 7 loaded as segment 8", count)
		}
		if readBack(t, written.Bytes(), 7, func(indexHeader) bool { return false }) != nil {
			t.Errorf("%d keys: the file loaded although the cover was refused", count)
		}
	}
}

// TestIndexFileUsesGivenOffsets requires writeIndex to write the offsets that a caller passes in place of the nodes'.
func TestIndexFileUsesGivenOffsets(t *testing.T) {
	keys, offsets := randomIndex(rand.New(rand.NewPCG(1, 1)), 50)
	moved := make([]int64, len(offsets))
	for i, offset := range offsets {
		moved[i] = offset + 1000
	}
	var written bytes.Buffer
	if _, err := writeIndex(&written, 0, indexHeaderOf(keys, newDeletedKeys(), 0, 1<<40, 1, 1000), keys, moved); err != nil {
		t.Fatal(err)
	}
	loaded := readBack(t, written.Bytes(), 0, func(indexHeader) bool { return true })
	if loaded == nil {
		t.Fatal("readIndex refused the file")
	}
	i := 0
	for currentNode := loaded.keys.head.next[0]; currentNode != nil; currentNode = currentNode.next[0] {
		if currentNode.offset != moved[i] {
			t.Fatalf("key %d has the offset %d, and the caller gave %d", i, currentNode.offset, moved[i])
		}
		i++
	}
}

// TestSortedIndexBuilderRefusesKeysOutOfOrder requires add to refuse a key that equals or sorts before the last one.
func TestSortedIndexBuilderRefusesKeysOutOfOrder(t *testing.T) {
	keys := newIndex()
	build := newSortedIndexBuilder(&keys)
	for _, key := range []string{"b", "c"} {
		if !build.add(key, 12, 1, 1, false) {
			t.Fatalf("add refused %q", key)
		}
	}
	for _, key := range []string{"c", "a", "b"} {
		if build.add(key, 12, 1, 1, false) {
			t.Errorf("add accepted %q after c", key)
		}
	}
	if keys.count != 2 || keys.liveBytes != 2*putBytes("b", 1) {
		t.Errorf("the index holds %d keys and %d live bytes", keys.count, keys.liveBytes)
	}
}
