package store

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"os"
	"slices"
)

// A Summary describes a store that verified, with the size and SHA-256 that docs/backup.md states.
type Summary struct {
	Sequence uint64
	Keys     int
	Size     int64
	SHA256   [sha256.Size]byte
}

func (summary Summary) String() string {
	return fmt.Sprintf("sequence %d, %d keys, %d bytes, sha256 %x", summary.Sequence, summary.Keys, summary.Size, summary.SHA256)
}

// Verify makes the checks that docs/backup.md lists on a directory's store.
func Verify(directory string) (Summary, error) { return verifyOn(disk{}, directory, treeName) }

// verifyOn is Verify with the tree's file under name, so a backup checks its tree before the file takes its name.
func verifyOn(files fileSystem, directory, name string) (summary Summary, err error) {
	defer guard(&err)
	pages, root, err := openSharedCheckpoint(files, directory, name)
	if err != nil {
		return summary, err
	}
	defer pages.close()
	segments, err := logSegments(files, directory)
	if err != nil {
		return summary, err
	}
	summed := sha256.New()
	if err := sum(summed, pages.file, &summary.Size); err != nil {
		return summary, err
	}
	free, valueFiles, _ := pages.readMeta(root)
	// live holds the bytes of each value file's records that the tree has yet to name.
	live := map[uint64]uint64{}
	places := map[valuePlace]bool{}
	// The order makes a store and its backup sum to the same SHA-256.
	slices.SortFunc(valueFiles, func(first, second valueFile) int { return cmp.Compare(first.number, second.number) })
	for _, held := range valueFiles {
		opened, err := pages.openValueFile(held.number)
		if err != nil {
			return summary, err
		}
		before := summary.Size
		if err := sum(summed, opened, &summary.Size); err != nil {
			return summary, err
		}
		if uint64(summary.Size-before) != held.size {
			return summary, fmt.Errorf("the value file %016x holds %d bytes and should hold %d", held.number, summary.Size-before, held.size)
		}
		live[held.number] = held.liveBytes()
	}
	// seen marks each page that the checkpoint uses or lists as free.
	seen := make([]bool, root.Pages)
	use := func(numbers ...uint32) {
		for _, number := range numbers {
			if number < 2 || number >= root.Pages || seen[number] {
				check(fmt.Errorf("the page %d of the tree is used twice or lies outside the tree", number))
			}
			seen[number] = true
		}
	}
	var walk func(number uint32, low, high string, bounded bool) (keys uint64)
	walk = func(number uint32, low, high string, bounded bool) (keys uint64) {
		node := pages.node(number)
		use(node.chain...)
		for i, held := range node.entries {
			if (node.leaf || i > 0) && (held.key < low || bounded && held.key >= high) || i > 0 && held.key <= node.entries[i-1].key {
				check(fmt.Errorf("the page %d of the tree holds the key %q out of order", number, held.key))
			}
			switch {
			case !node.leaf:
				childLow, childHigh, childBounded := low, high, bounded
				if i > 0 {
					childLow = held.key
				}
				if i+1 < len(node.entries) {
					childHigh, childBounded = node.entries[i+1].key, true
				}
				under := walk(held.page, childLow, childHigh, childBounded)
				if under != held.keys {
					check(fmt.Errorf("the page %d of the tree states %d keys under the key %q, which holds %d", number, held.keys, held.key, under))
				}
				keys += under
				continue
			case !isInline(held.length):
				place := *held.place
				if _, named := live[place.number]; !named || places[place] || live[place.number] < recordBytes(held.key, held.length) {
					check(fmt.Errorf("the value of %q lies outside the live records of the value files", held.key))
				}
				places[place], live[place.number] = true, live[place.number]-recordBytes(held.key, held.length)
				if _, err := pages.readValue(nil, held.key, held.item); err != nil {
					check(fmt.Errorf("the value of %q is damaged: %w", held.key, err))
				}
			}
			keys++
		}
		return keys
	}
	if root.Root.Present {
		summary.Keys = int(walk(root.Root.Number, "", "", false))
	}
	for number, unnamed := range live {
		if unnamed != 0 {
			check(fmt.Errorf("the value file %016x counts %d live bytes that the tree does not name", number, unnamed))
		}
	}
	if root.Meta.Present {
		_, chain := pages.readChain(root.Meta.Number)
		use(chain...)
	}
	use(free...)
	for number := 2; number < len(seen); number++ {
		if !seen[number] {
			check(fmt.Errorf("the page %d of the tree is neither used nor free", number))
		}
	}
	following, err := followingSegments(segments, root)
	if err != nil {
		return summary, err
	}
	if len(following) == 0 {
		return summary, fmt.Errorf("the directory lacks the segment %d", root.Segment)
	}
	checksum := root.Checksum
	summary.Sequence = root.Sequence
	// changed maps each key that the log changes to whether the store holds it after the log.
	changed := map[string]bool{}
	for _, segment := range following {
		logFile, err := files.OpenFile(segmentPath(directory, segment), os.O_RDONLY, 0)
		if err != nil {
			return summary, err
		}
		defer logFile.Close()
		size, err := rewoundSize(logFile)
		if err != nil {
			return summary, err
		}
		marked := true
		good, err := readRecords(logFile, segment, checksum, size, func(record logRecord) error {
			if marked = record.isMarker; !marked {
				summary.Sequence = record.sequence
			}
			for _, currentChange := range record.changes {
				changed[currentChange.key] = !currentChange.isDelete
			}
			checksum = record.chainedChecksum
			return nil
		})
		if err != nil {
			return summary, err
		}
		if good != size || !marked {
			return summary, fmt.Errorf("segment %d does not end at a marker, and its last whole record ends at offset %d of %d", segment, good, size)
		}
		if err := sum(summed, logFile, &summary.Size); err != nil {
			return summary, err
		}
	}
	for key, present := range changed {
		if _, held := pages.find(root.Root, key); held != present {
			if present {
				summary.Keys++
			} else {
				summary.Keys--
			}
		}
	}
	copy(summary.SHA256[:], summed.Sum(nil))
	return summary, nil
}

func sum(summed hash.Hash, opened file, size *int64) error {
	if _, err := opened.Seek(0, io.SeekStart); err != nil {
		return err
	}
	read, err := io.Copy(summed, opened)
	*size += read
	return err
}
