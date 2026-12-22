package store

import (
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
)

// A pending operation changed a file after its last durable sync. A failed sync sets syncFailed for
// good, and a later sync sets forced on the others, which are durable and keep their place.
type pending struct {
	operation  operation
	syncFailed bool
	forced     bool
}

type powerCutInode struct {
	durable []byte
	pending []pending
}

type powerCutBase struct {
	inodes       map[int]*powerCutInode
	durableNames map[string]int
	pendingNames []operation
}

func newPowerCutBase(initial map[string][]byte) *powerCutBase {
	b := &powerCutBase{inodes: map[int]*powerCutInode{}, durableNames: map[string]int{}}
	sorted := make([]string, 0, len(initial))
	for name := range initial {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	for inodeNumber, name := range sorted {
		b.inodes[inodeNumber] = &powerCutInode{durable: append([]byte(nil), initial[name]...)}
		b.durableNames[name] = inodeNumber
	}
	return b
}

func applyName(names map[string]int, o operation) {
	switch o.action {
	case actionCreate:
		names[o.name] = o.inode
	case actionRename:
		if names[o.name] == o.inode {
			delete(names, o.name)
		}
		names[o.to] = o.inode
	case actionRemove:
		if at, held := names[o.name]; held && at == o.inode {
			delete(names, o.name)
		}
	}
}

func (b *powerCutBase) advance(o operation) {
	switch o.action {
	case actionCreate:
		b.inodes[o.inode] = &powerCutInode{}
		b.pendingNames = append(b.pendingNames, o)
	case actionRename, actionRemove:
		b.pendingNames = append(b.pendingNames, o)
	case actionSyncDirectory:
		for _, held := range b.pendingNames {
			applyName(b.durableNames, held)
		}
		b.pendingNames = nil
	case actionWrite, actionTruncate:
		at := b.inodes[o.inode]
		at.pending = append(at.pending, pending{operation: o})
	case actionSyncFail:
		at := b.inodes[o.inode]
		for i := range at.pending {
			if !at.pending[i].forced {
				at.pending[i].syncFailed = true
			}
		}
	case actionSync:
		at := b.inodes[o.inode]
		anyFailed := false
		for _, held := range at.pending {
			anyFailed = anyFailed || held.syncFailed
		}
		if anyFailed {
			for i := range at.pending {
				at.pending[i].forced = !at.pending[i].syncFailed
			}
			return
		}
		for _, held := range at.pending {
			if held.operation.action == actionTruncate {
				at.durable = resize(at.durable, held.operation.size)
			} else {
				at.durable = writeAt(at.durable, held.operation.offset, held.operation.data)
			}
		}
		at.pending = nil
	}
}

// An uncertainChange is one independent choice: whether a name operation reached the disk, or what a data
// operation left there.
type uncertainChange struct {
	name          *operation
	inode         int
	data          *operation
	options       int
	partlyWritten []int
}

func (b *powerCutBase) uncertainChanges(random *rand.Rand) []uncertainChange {
	var uncertainChanges []uncertainChange
	for i := range b.pendingNames {
		uncertainChanges = append(uncertainChanges, uncertainChange{name: &b.pendingNames[i], options: 2})
	}
	reachable := map[int]bool{}
	for _, inodeNumber := range b.durableNames {
		reachable[inodeNumber] = true
	}
	for _, held := range b.pendingNames {
		reachable[held.inode] = true
	}
	inodeNumbers := make([]int, 0, len(reachable))
	for inodeNumber := range reachable {
		inodeNumbers = append(inodeNumbers, inodeNumber)
	}
	sort.Ints(inodeNumbers)
	for _, inodeNumber := range inodeNumbers {
		at := b.inodes[inodeNumber]
		for i := range at.pending {
			held := &at.pending[i]
			s := uncertainChange{inode: inodeNumber, data: &held.operation, options: 2}
			if held.forced {
				s.options = 1
			} else if held.operation.action == actionWrite {
				// A write of at most 24 bytes is cut at every byte count. A longer write is cut around a
				// record's header, in its middle, near its end, and at two random counts.
				length := len(held.operation.data)
				points := []int{1, 3, 4, 7, 8, 9, 11, 12, 13, 20, length / 2, length - 9, length - 1}
				if length <= 24 {
					points = points[:0]
					for k := 1; k < length; k++ {
						points = append(points, k)
					}
				} else {
					points = append(points, 1+random.IntN(length-1), 1+random.IntN(length-1))
				}
				slices.Sort(points)
				s.partlyWritten = slices.DeleteFunc(slices.Compact(points), func(k int) bool { return k < 1 || k >= length })
				s.options = 3 + 2*len(s.partlyWritten)
			}
			uncertainChanges = append(uncertainChanges, s)
		}
	}
	return uncertainChanges
}

// filesAfterChoice returns the files that one choice of every uncertain change leaves, and a description of the choice.
func (b *powerCutBase) filesAfterChoice(uncertainChanges []uncertainChange, choice []int) (map[string][]byte, string) {
	names := map[string]int{}
	for name, inodeNumber := range b.durableNames {
		names[name] = inodeNumber
	}
	inodeData := map[int][]byte{}
	var outcomes []string
	for i := range uncertainChanges {
		s := &uncertainChanges[i]
		if s.name != nil {
			if choice[i] == 1 {
				applyName(names, *s.name)
			}
			outcomes = append(outcomes, fmt.Sprintf("%v=%v", *s.name, choice[i] == 1))
			continue
		}
		data, started := inodeData[s.inode]
		if !started {
			data = append([]byte(nil), b.inodes[s.inode].durable...)
		}
		option := choice[i]
		if s.options == 1 {
			option = 1
		}
		o, outcome := *s.data, "lost"
		end := max(o.offset+int64(len(o.data)), int64(len(data)))
		switch {
		case option == 0:
		case o.action == actionTruncate:
			data, outcome = resize(data, o.size), "kept"
		case option == 1:
			data, outcome = writeAt(data, o.offset, o.data), "kept"
		case option == 2:
			data, outcome = resize(data, end), "length without bytes"
		case option-3 < len(s.partlyWritten):
			partlyWritten := s.partlyWritten[option-3]
			data, outcome = writeAt(data, o.offset, o.data[:partlyWritten]), fmt.Sprintf("first %d bytes", partlyWritten)
		default:
			partlyWritten := s.partlyWritten[option-3-len(s.partlyWritten)]
			data, outcome = resize(writeAt(data, o.offset, o.data[:partlyWritten]), end), fmt.Sprintf("first %d bytes and the full length", partlyWritten)
		}
		inodeData[s.inode] = data
		outcomes = append(outcomes, fmt.Sprintf("%v=%s", *s.data, outcome))
	}
	files := map[string][]byte{}
	for name, inodeNumber := range names {
		if data, changed := inodeData[inodeNumber]; changed {
			files[name] = data
		} else {
			files[name] = b.inodes[inodeNumber].durable
		}
	}
	return files, strings.Join(outcomes, ", ")
}

// states calls each for the distinct disk states after the operations advanced so far. It visits every
// combination when there are at most limit, and otherwise the all-lost and all-kept combinations and
// limit random ones. It reports whether it visited every combination.
func (b *powerCutBase) states(random *rand.Rand, limit int, each func(files map[string][]byte, description string)) bool {
	uncertainChanges := b.uncertainChanges(random)
	total := 1
	for _, s := range uncertainChanges {
		if total *= s.options; total > limit {
			total = limit + 1
			break
		}
	}
	seen := map[uint64]bool{}
	visit := func(choice []int) {
		files, description := b.filesAfterChoice(uncertainChanges, choice)
		hash := fnv.New64a()
		for _, name := range slices.Sorted(maps.Keys(files)) {
			fmt.Fprintf(hash, "%s\x00%d\x00", name, len(files[name]))
			hash.Write(files[name])
		}
		if print := hash.Sum64(); !seen[print] {
			seen[print] = true
			each(files, description)
		}
	}
	choice := make([]int, len(uncertainChanges))
	if total <= limit {
		for {
			visit(choice)
			at := 0
			for at < len(uncertainChanges) {
				if choice[at]++; choice[at] < uncertainChanges[at].options {
					break
				}
				choice[at] = 0
				at++
			}
			if at == len(uncertainChanges) {
				return true
			}
		}
	}
	visit(choice)
	for i := range choice {
		choice[i] = 1
	}
	visit(choice)
	for range limit {
		for i := range choice {
			choice[i] = random.IntN(uncertainChanges[i].options)
		}
		visit(choice)
	}
	return false
}

func (m *memoryFileSystem) powerCutBaseAfter(upTo int) *powerCutBase {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	b := newPowerCutBase(m.initial)
	for _, o := range m.operations[:upTo] {
		b.advance(o)
	}
	return b
}
