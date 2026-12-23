package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
)

// openedBothWays opens copies of files by the index file and by a replay of the whole data log, requires the two
// states and their contents to be equal, and reports whether the first open used the index file.
func openedBothWays(t *testing.T, files map[string][]byte) bool {
	t.Helper()
	indexed, err := openWith(newMemoryFileSystem(files), "d", true)
	if err != nil {
		t.Fatalf("the open with the index fails: %v", err)
	}
	replayed, err := replayOf(indexed, files)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDeletedKeys(indexed); err != nil {
		t.Fatal(err)
	}
	found, err := contents(indexed)
	if err != nil {
		t.Fatal(err)
	}
	if expected, err := contents(replayed); err != nil || !maps.Equal(found, expected) {
		t.Fatalf("the open with the index holds %s and the replay %s (%v)", short(found), short(expected), err)
	}
	return indexed.covered > 0
}

// closedCopy opens a copy of files, closes it so that it writes its index file, and returns the files that result.
func closedCopy(t *testing.T, files map[string][]byte) map[string][]byte {
	t.Helper()
	memory := newMemoryFileSystem(files)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return memory.volatile()
}

// smallStore returns the files of a store that holds puts, overwrites, deletes, and a compressed value.
func smallStore(t *testing.T) map[string][]byte {
	t.Helper()
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetCompression(16, 5); err != nil {
		t.Fatal(err)
	}
	for i := range 12 {
		if err := store.Update(func(transaction *Transaction) error {
			transaction.Put([]byte(fmt.Sprintf("key%02d", i)), bytes.Repeat([]byte{byte('a' + i)}, 4+20*(i%3)))
			transaction.Put([]byte(fmt.Sprintf("key%02d", i/2)), []byte("again"))
			if i%4 == 3 {
				transaction.Delete([]byte(fmt.Sprintf("key%02d", i-2)))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	return memory.volatile()
}

// TestIndexFileOpenEqualsReplay opens the disk after each step of the workloads and after a close that writes an
// index file of it, by the index file and by replay, and requires equal states.
func TestIndexFileOpenEqualsReplay(t *testing.T) {
	used, opens := 0, 0
	for seed := uint64(1); seed <= 3; seed++ {
		memory := newMemoryFileSystem(nil)
		store, err := openOn(memory, "d")
		if err != nil {
			t.Fatal(err)
		}
		for i, workloadStep := range workload(seed) {
			if store, err = runStep(store, memory, workloadStep); err != nil && err != errCondition {
				t.Fatalf("workload %d step %d: %v", seed, i, err)
			}
			for _, files := range []map[string][]byte{memory.volatile(), closedCopy(t, memory.volatile())} {
				opens++
				if openedBothWays(t, files) {
					used++
				}
			}
		}
	}
	if used < opens/3 {
		t.Errorf("only %d of %d opens used an index file", used, opens)
	}
	t.Logf("%d of %d opens used an index file and equaled a replay.", used, opens)
}

// TestIndexFileWithATail pairs the index file of an earlier state with the log of a later one, so Open reads the
// keys from the index file and the commits after its covered position from the log.
func TestIndexFileWithATail(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, store, "a", "b", "c")
	deleteKeys(t, store, "b")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if store, err = openOn(memory, "d"); err != nil {
		t.Fatal(err)
	}
	covered := int(store.covered)
	putKeys(t, store, "b", "d", "e")
	deleteKeys(t, store, "a", "d")
	files := memory.volatile()
	indexed, err := openWith(newMemoryFileSystem(files), "d", true)
	if err != nil {
		t.Fatal(err)
	}
	if int(indexed.covered) != covered || indexed.size <= indexed.covered {
		t.Fatalf("the open covered %d bytes of a log of %d, and the index file covers %d", indexed.covered, indexed.size, covered)
	}
	if !openedBothWays(t, files) {
		t.Fatal("the open did not use the index file")
	}
}

// TestIndexFileThatIsPartiallyWrittenOrDamagedFallsBackToReplay cuts the index file at each length and changes each of its
// bytes, and requires an Open that replays the log, holds the log's contents, and writes nothing wrong.
func TestIndexFileThatIsPartiallyWrittenOrDamagedFallsBackToReplay(t *testing.T) {
	files := smallStore(t)
	index := files["00000000"+indexFileSuffix]
	if len(index) == 0 || !openedBothWays(t, files) {
		t.Fatal("the store left no usable index file")
	}
	with := func(changed []byte) map[string][]byte {
		copied := maps.Clone(files)
		copied["00000000"+indexFileSuffix] = changed
		return copied
	}
	for length := range len(index) {
		if openedBothWays(t, with(index[:length])) {
			t.Fatalf("an index file cut to %d of %d bytes was used", length, len(index))
		}
	}
	for at := range index {
		changed := bytes.Clone(index)
		changed[at] ^= 0xff
		if openedBothWays(t, with(changed)) {
			t.Fatalf("an index file with byte %d of %d changed was used", at, len(index))
		}
	}
	if openedBothWays(t, with(append(bytes.Clone(index), 0))) {
		t.Fatal("an index file with a byte after its last record was used")
	}
}

// recordsOf splits the bytes of an index file into its records.
func recordsOf(t *testing.T, index []byte) [][]byte {
	t.Helper()
	var records [][]byte
	for at := 0; at < len(index); {
		end := at + headerBytes + int(binary.BigEndian.Uint32(index[at:]))
		records = append(records, index[at:end])
		at = end
	}
	return records
}

// withRecomputedChecksums joins payloads into an index file of a segment whose records carry valid headers.
func withRecomputedChecksums(segment uint32, payloads [][]byte) []byte {
	var joined []byte
	chainedChecksum := segment
	for _, payload := range payloads {
		record := writeHeader(append(make([]byte, headerBytes), payload...), chainedChecksum)
		chainedChecksum = binary.BigEndian.Uint32(record[8:])
		joined = append(joined, record...)
	}
	return joined
}

// TestIndexFileThatLiesFallsBackToReplay gives Open index files whose records are whole and whose headers hold
// valid checksums, but whose content describes another log.
func TestIndexFileThatLiesFallsBackToReplay(t *testing.T) {
	files := smallStore(t)
	name := "00000000" + indexFileSuffix
	records := recordsOf(t, files[name])
	payloads := make([][]byte, len(records))
	for i, record := range records {
		payloads[i] = record[headerBytes:]
	}
	const (
		versionAt  = 1 + len(indexMagic)
		segmentAt  = versionAt + 4
		endAt      = segmentAt + 4
		checksumAt = endAt + 8
		keysAt     = checksumAt + 4 + 3*8
	)
	changed := func(mutate func(payloads [][]byte)) map[string][]byte {
		copied := make([][]byte, len(payloads))
		for i := range payloads {
			copied[i] = bytes.Clone(payloads[i])
		}
		mutate(copied)
		return map[string][]byte{"00000000.log": files["00000000.log"], name: withRecomputedChecksums(0, copied)}
	}
	cases := map[string]map[string][]byte{
		"an unknown format version": changed(func(copiedPayloads [][]byte) { binary.BigEndian.PutUint32(copiedPayloads[0][versionAt:], 2) }),
		"another segment":           changed(func(copiedPayloads [][]byte) { binary.BigEndian.PutUint32(copiedPayloads[0][segmentAt:], 1) }),
		"a wrong chained checksum":  changed(func(copiedPayloads [][]byte) { copiedPayloads[0][checksumAt] ^= 1 }),
		"an end before the marker": changed(func(copiedPayloads [][]byte) {
			binary.BigEndian.PutUint64(copiedPayloads[0][endAt:], uint64(headerBytes))
		}),
		"an end past the log": changed(func(copiedPayloads [][]byte) {
			binary.BigEndian.PutUint64(copiedPayloads[0][endAt:], uint64(len(files["00000000.log"]))+headerBytes)
		}),
		"one key too many": changed(func(copiedPayloads [][]byte) {
			binary.BigEndian.PutUint64(copiedPayloads[0][keysAt:], binary.BigEndian.Uint64(copiedPayloads[0][keysAt:])+1)
		}),
		"one key too few": changed(func(copiedPayloads [][]byte) {
			binary.BigEndian.PutUint64(copiedPayloads[0][keysAt:], binary.BigEndian.Uint64(copiedPayloads[0][keysAt:])-1)
		}),
		"a chunk before the header": changed(func(copiedPayloads [][]byte) {
			copiedPayloads[0], copiedPayloads[1] = copiedPayloads[1], copiedPayloads[0]
		}),
		"a second header": changed(func(copiedPayloads [][]byte) { copiedPayloads[1] = copiedPayloads[0] }),
	}
	cases["no key records"] = map[string][]byte{"00000000.log": files["00000000.log"], name: withRecomputedChecksums(0, payloads[:1])}
	cases["a chunk that repeats"] = map[string][]byte{"00000000.log": files["00000000.log"], name: withRecomputedChecksums(0, append(slices.Clone(payloads), payloads[1]))}
	for label, held := range cases {
		if openedBothWays(t, held) {
			t.Errorf("an index file with %s was used", label)
		}
	}
}

// TestIndexFileOfAnotherLogFallsBackToReplay pairs an index file with the log of another history, with a log that
// ends before the covered position, and with the log of an index file's segment under another number.
func TestIndexFileOfAnotherLogFallsBackToReplay(t *testing.T) {
	name := "00000000" + indexFileSuffix
	first, second := smallStore(t), map[string][]byte{}
	other := newMemoryFileSystem(nil)
	store, err := openOn(other, "d")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 12 {
		putKeys(t, store, fmt.Sprintf("key%02d", i), fmt.Sprintf("other%02d", i))
	}
	store.Close()
	second = other.volatile()
	if openedBothWays(t, map[string][]byte{"00000000.log": second["00000000.log"], name: first[name]}) {
		t.Error("the index file of one history was used with the log of another")
	}
	log := first["00000000.log"]
	for _, end := range []int{len(log) - headerBytes, len(log) / 2, headerBytes, 0} {
		if openedBothWays(t, map[string][]byte{"00000000.log": log[:end], name: first[name]}) {
			t.Errorf("the index file was used with a log cut to %d of %d bytes", end, len(log))
		}
	}
	// A compaction makes segment 1 and its index file, and an index file of segment 0 beside it is left over.
	compacted := newMemoryFileSystem(first)
	reopened, err := openOn(compacted, "d")
	if err != nil {
		t.Fatal(err)
	}
	reopened.Compact()
	reopened.Close()
	files := compacted.volatile()
	files[name] = first[name]
	again := newMemoryFileSystem(files)
	if _, err := openOn(again, "d"); err != nil {
		t.Fatal(err)
	}
	names := slices.Sorted(maps.Keys(again.volatile()))
	if !slices.Equal(names, []string{"00000001" + indexFileSuffix, "00000001.log"}) {
		t.Errorf("after the open of segment 1 the directory holds %v", names)
	}
}

// TestIndexFileNamesAreSegmentNumbers checks which entries of a directory name an index file.
func TestIndexFileNamesAreSegmentNumbers(t *testing.T) {
	for entry, expected := range map[string]bool{
		"00000007.index-log": true, "0000007.index-log": false, "00000007.index-log.tmp": false, "0000000a.index-log": false,
		"00000007.log": false, "+0000007.index-log": false, "00000007index-log": false,
	} {
		if _, isIndex := indexSegment(entry); isIndex != expected {
			t.Errorf("indexSegment(%q) says %v", entry, isIndex)
		}
	}
	if segment, _ := indexSegment("00000012.index-log"); segment != 12 {
		t.Errorf("the segment of 00000012.index-log is %d", segment)
	}
}

// TestIndexFileIsDueAfterEnoughGrowth lowers the thresholds and requires an index file once the log has grown by the
// after bytes and by the rewrite ratio times the index file's size, and none while the store ignores the index.
func TestIndexFileIsDueAfterEnoughGrowth(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetIndexFile(0, 1); err == nil {
		t.Error("after bytes of 0 were accepted")
	}
	if err := store.SetIndexFile(100, -1); err == nil {
		t.Error("a negative ratio was accepted")
	}
	if err := store.SetIndexFile(300, 2); err != nil {
		t.Fatal(err)
	}
	indexFiles := 0
	var last, lastSize int64
	for i := range 60 {
		putKeys(t, store, fmt.Sprintf("key%03d", i))
		if err := store.CompactIfDue(); err != nil {
			t.Fatal(err)
		}
		if store.covered != last {
			indexFiles++
			if growth := store.covered - last; growth < 300 || growth < 2*lastSize {
				t.Errorf("the index file at %d came after a growth of %d bytes, and the one before it was %d bytes", store.covered, growth, lastSize)
			}
			last, lastSize = store.covered, store.indexSize
		}
	}
	if indexFiles < 2 {
		t.Fatalf("the log grew to %d bytes and %d index files followed", store.size, indexFiles)
	}
	if !openedBothWays(t, memory.volatile()) {
		t.Error("the open did not use the index file")
	}
	ignoring, err := openWith(newMemoryFileSystem(memory.volatile()), "d", false)
	if err != nil {
		t.Fatal(err)
	}
	putKeys(t, ignoring, "after")
	if err := ignoring.CompactIfDue(); err != nil {
		t.Fatal(err)
	}
	if err := ignoring.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestStoreWithoutIndexFileReadsAndWritesNoIndexFile opens a directory that holds a usable index file, commits, and closes.
func TestStoreWithoutIndexFileReadsAndWritesNoIndexFile(t *testing.T) {
	files := smallStore(t)
	name := "00000000" + indexFileSuffix
	memory := newMemoryFileSystem(files)
	store, err := openWith(memory, "d", false)
	if err != nil {
		t.Fatal(err)
	}
	if store.covered != 0 {
		t.Fatal("the store read the index file")
	}
	putKeys(t, store, "later")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if after := memory.volatile(); !bytes.Equal(after[name], files[name]) {
		t.Error("the store wrote the index file")
	}
	// The older index file still covers a prefix of the longer log, so a later open takes it and reads the rest.
	if !openedBothWays(t, memory.volatile()) {
		t.Error("the older index file was not used")
	}
}

// TestVerifyIndexOnDisk verifies a directory's index file, then changes a version in it and tears it, and rebuilds it.
func TestVerifyIndexOnDisk(t *testing.T) {
	directory := t.TempDir()
	store, err := Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 50 {
		putKeys(t, store, fmt.Sprintf("key%03d", i))
	}
	deleteKeys(t, store, "key007")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	summary, indexSummary, err := VerifyIndex(directory)
	if err != nil || indexSummary.Keys != 49 || indexSummary.Covered != summary.Size || !strings.Contains(indexSummary.String(), "49 keys") {
		t.Fatalf("VerifyIndex gave %v, %v, %v", summary, indexSummary, err)
	}
	if err := RebuildIndex(directory); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyIndex(directory); err != nil {
		t.Fatal(err)
	}
	// An index file whose records are whole but state another version for a key.
	index, err := os.ReadFile(indexPath(directory, 0))
	if err != nil {
		t.Fatal(err)
	}
	records := recordsOf(t, index)
	payloads := make([][]byte, len(records))
	for i, record := range records {
		payloads[i] = bytes.Clone(record[headerBytes:])
	}
	fieldDecoder := decoder{payload: payloads[1], at: 1}
	fieldDecoder.uvarint()
	fieldDecoder.uvarint()
	fieldDecoder.bytes(5)
	fieldDecoder.varint()
	fieldDecoder.uvarint()
	payloads[1][fieldDecoder.at] ^= 1
	if err := os.WriteFile(indexPath(directory, 0), withRecomputedChecksums(0, payloads), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyIndex(directory); err == nil || !strings.Contains(err.Error(), "differ") {
		t.Errorf("an index file with a wrong version verified: %v", err)
	}
	if err := os.WriteFile(indexPath(directory, 0), index[:len(index)/2], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyIndex(directory); err == nil {
		t.Error("a partially written index file verified")
	}
	if err := RebuildIndex(directory); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyIndex(directory); err != nil {
		t.Fatal(err)
	}
}

// TestDamagedMiddleWithAnIndexFile flips each bit of each record header of a log that an index file covers. Open
// reads only the records after the covered position, so it holds every record or, when the flip is in the marker that ends the
// log, replays and refuses. Verify refuses every flip.
func TestDamagedMiddleWithAnIndexFile(t *testing.T) {
	files := smallStore(t)
	valid, index := files["00000000.log"], files["00000000"+indexFileSuffix]
	models, ends, _ := referenceReplay(valid)
	full := models[len(models)-1]
	opened, refused := 0, 0
	for entry := 0; entry < len(ends)-1; entry++ {
		for bit := 0; bit <= headerBytes*8 && ends[entry]+bit/8 < ends[entry+1]; bit++ {
			damaged := bytes.Clone(valid)
			damaged[ends[entry]+bit/8] ^= 1 << (bit % 8)
			if _, err := verifyBytes(0, damaged); err == nil {
				t.Fatalf("verify accepted bit %d of entry %d flipped", bit, entry)
			}
			store, err := openOn(newMemoryFileSystem(map[string][]byte{"00000000.log": damaged, "00000000" + indexFileSuffix: index}), "d")
			if err != nil {
				refused++
				if entry < len(ends)-2 {
					t.Fatalf("bit %d of entry %d flipped, and Open refused a log that the index file covers: %v", bit, entry, err)
				}
				continue
			}
			opened++
			if found, _ := contents(store); !maps.Equal(found, full) && store.hasIndexFile {
				if entry >= len(ends)-2 {
					continue
				}
				t.Fatalf("bit %d of entry %d flipped, and Open holds %s", bit, entry, short(found))
			}
		}
	}
	t.Logf("Open refused %d damaged logs and opened %d.", refused, opened)
}

// FuzzIndexFile gives Open a valid log with an index file that the script changes, or with the script's bytes in
// place of the index file. Open must succeed and hold what a replay of the log holds.
func FuzzIndexFile(f *testing.F) {
	f.Add([]byte{0, 0, 40, 3})
	f.Add([]byte{1, 0, 99, 0})
	f.Add([]byte{0x80, 'G', 'L', 'I', 'X'})
	f.Add([]byte{2, 0, 3, 0, 3, 0, 9, 1})
	files := func() map[string][]byte {
		memory := newMemoryFileSystem(nil)
		store, err := openOn(memory, "d")
		if err != nil {
			panic(err)
		}
		for i := range 8 {
			store.Update(func(transaction *Transaction) error {
				transaction.Put([]byte(fmt.Sprintf("k%d", i)), []byte(strings.Repeat("v", i)))
				transaction.Delete([]byte(fmt.Sprintf("k%d", i/3)))
				return nil
			})
		}
		store.Close()
		return memory.volatile()
	}()
	name := "00000000" + indexFileSuffix
	f.Fuzz(func(t *testing.T, script []byte) {
		held := maps.Clone(files)
		index := bytes.Clone(held[name])
		if len(script) > 0 && script[0]&0x80 != 0 {
			index = script[1:]
		} else {
			for ; len(script) >= 4; script = script[4:] {
				at := int(binary.BigEndian.Uint16(script[1:]))
				switch script[0] % 3 {
				case 0:
					if len(index) > 0 {
						index[at%len(index)] ^= 1 << (script[3] & 7)
					}
				case 1:
					index = index[:at%(len(index)+1)]
				case 2:
					index = slices.Insert(index, at%(len(index)+1), script[3])
				}
			}
		}
		held[name] = index
		openedBothWays(t, held)
	})
}

// TestReplicaWritesItsOwnIndexFile receives a primary's segment with AppendLog and a segment copy, and requires
// each to leave an index file that equals a replay.
func TestReplicaWritesItsOwnIndexFile(t *testing.T) {
	primaryMemory := newMemoryFileSystem(nil)
	primary, err := openOn(primaryMemory, "p")
	if err != nil {
		t.Fatal(err)
	}
	replicaMemory := newMemoryFileSystem(nil)
	replica, err := openOn(replicaMemory, "f")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		putKeys(t, primary, fmt.Sprintf("key%02d", i))
		deleteKeys(t, primary, fmt.Sprintf("key%02d", i/2))
		chunk := primaryMemory.volatile()["00000000.log"]
		if err := replica.AppendLog(chunk[replica.size:]); err != nil {
			t.Fatal(err)
		}
	}
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}
	if !openedBothWays(t, replicaMemory.volatile()) {
		t.Error("the replica's close left no index file")
	}
	if err := primary.Compact(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openOn(newMemoryFileSystem(replicaMemory.volatile()), "f")
	if err != nil {
		t.Fatal(err)
	}
	segmentCopy, err := reopened.BeginSegmentCopy(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := segmentCopy.Append(primaryMemory.volatile()["00000001.log"]); err != nil {
		t.Fatal(err)
	}
	if err := segmentCopy.Finish(); err != nil {
		t.Fatal(err)
	}
	files := reopened.files.(*memoryFileSystem).volatile()
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	if !slices.Equal(names, []string{"00000001" + indexFileSuffix, "00000001.log"}) {
		t.Fatalf("the segment copy left %v", names)
	}
	if !openedBothWays(t, files) {
		t.Error("the segment copy's index file was not used")
	}
}
