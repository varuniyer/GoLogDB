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
	base := &powerCutBase{inodes: map[int]*powerCutInode{}, durableNames: map[string]int{}}
	sorted := make([]string, 0, len(initial))
	for name := range initial {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	for inodeNumber, name := range sorted {
		base.inodes[inodeNumber] = &powerCutInode{durable: append([]byte(nil), initial[name]...)}
		base.durableNames[name] = inodeNumber
	}
	return base
}

func applyName(names map[string]int, performed operation) {
	switch performed.action {
	case actionCreate:
		names[performed.name] = performed.inode
	case actionRename:
		if names[performed.name] == performed.inode {
			delete(names, performed.name)
		}
		names[performed.to] = performed.inode
	case actionRemove:
		if at, held := names[performed.name]; held && at == performed.inode {
			delete(names, performed.name)
		}
	}
}

func (base *powerCutBase) advance(performed operation) {
	switch performed.action {
	case actionCreate:
		base.inodes[performed.inode] = &powerCutInode{}
		base.pendingNames = append(base.pendingNames, performed)
	case actionRename, actionRemove:
		base.pendingNames = append(base.pendingNames, performed)
	case actionSyncDirectory:
		for _, held := range base.pendingNames {
			applyName(base.durableNames, held)
		}
		base.pendingNames = nil
	case actionWrite, actionTruncate:
		at := base.inodes[performed.inode]
		at.pending = append(at.pending, pending{operation: performed})
	case actionSyncFail:
		at := base.inodes[performed.inode]
		for i := range at.pending {
			if !at.pending[i].forced {
				at.pending[i].syncFailed = true
			}
		}
	case actionSync:
		at := base.inodes[performed.inode]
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
	name             *operation
	inode            int
	data             *operation
	options          int
	partiallyWritten []int
}

func (base *powerCutBase) uncertainChanges(random *rand.Rand) []uncertainChange {
	var uncertainChanges []uncertainChange
	for i := range base.pendingNames {
		uncertainChanges = append(uncertainChanges, uncertainChange{name: &base.pendingNames[i], options: 2})
	}
	reachable := map[int]bool{}
	for _, inodeNumber := range base.durableNames {
		reachable[inodeNumber] = true
	}
	for _, held := range base.pendingNames {
		reachable[held.inode] = true
	}
	inodeNumbers := make([]int, 0, len(reachable))
	for inodeNumber := range reachable {
		inodeNumbers = append(inodeNumbers, inodeNumber)
	}
	sort.Ints(inodeNumbers)
	for _, inodeNumber := range inodeNumbers {
		at := base.inodes[inodeNumber]
		for i := range at.pending {
			held := &at.pending[i]
			uncertain := uncertainChange{inode: inodeNumber, data: &held.operation, options: 2}
			if held.forced {
				uncertain.options = 1
			} else if held.operation.action == actionWrite {
				// A write of at most 24 bytes is cut at every byte count. A longer write is cut around a
				// record's header, in its middle, near its end, and at two random counts.
				length := len(held.operation.data)
				points := []int{1, 3, 4, 7, 8, 9, 11, 12, 13, 20, length / 2, length - 9, length - 1}
				if length <= 24 {
					points = points[:0]
					for position := 1; position < length; position++ {
						points = append(points, position)
					}
				} else {
					points = append(points, 1+random.IntN(length-1), 1+random.IntN(length-1))
				}
				slices.Sort(points)
				uncertain.partiallyWritten = slices.DeleteFunc(slices.Compact(points), func(position int) bool { return position < 1 || position >= length })
				uncertain.options = 3 + 2*len(uncertain.partiallyWritten)
			}
			uncertainChanges = append(uncertainChanges, uncertain)
		}
	}
	return uncertainChanges
}

// filesAfterChoice returns the files that one choice of every uncertain change leaves, and a description of the choice.
func (base *powerCutBase) filesAfterChoice(uncertainChanges []uncertainChange, choice []int) (map[string][]byte, string) {
	names := map[string]int{}
	for name, inodeNumber := range base.durableNames {
		names[name] = inodeNumber
	}
	inodeData := map[int][]byte{}
	var outcomes []string
	for i := range uncertainChanges {
		uncertain := &uncertainChanges[i]
		if uncertain.name != nil {
			if choice[i] == 1 {
				applyName(names, *uncertain.name)
			}
			outcomes = append(outcomes, fmt.Sprintf("%v=%v", *uncertain.name, choice[i] == 1))
			continue
		}
		data, started := inodeData[uncertain.inode]
		if !started {
			data = append([]byte(nil), base.inodes[uncertain.inode].durable...)
		}
		option := choice[i]
		if uncertain.options == 1 {
			option = 1
		}
		performed, outcome := *uncertain.data, "lost"
		end := max(performed.offset+int64(len(performed.data)), int64(len(data)))
		switch {
		case option == 0:
		case performed.action == actionTruncate:
			data, outcome = resize(data, performed.size), "kept"
		case option == 1:
			data, outcome = writeAt(data, performed.offset, performed.data), "kept"
		case option == 2:
			data, outcome = resize(data, end), "length without bytes"
		case option-3 < len(uncertain.partiallyWritten):
			partiallyWritten := uncertain.partiallyWritten[option-3]
			data, outcome = writeAt(data, performed.offset, performed.data[:partiallyWritten]), fmt.Sprintf("first %d bytes", partiallyWritten)
		default:
			partiallyWritten := uncertain.partiallyWritten[option-3-len(uncertain.partiallyWritten)]
			data, outcome = resize(writeAt(data, performed.offset, performed.data[:partiallyWritten]), end), fmt.Sprintf("first %d bytes and the full length", partiallyWritten)
		}
		inodeData[uncertain.inode] = data
		outcomes = append(outcomes, fmt.Sprintf("%v=%s", *uncertain.data, outcome))
	}
	files := map[string][]byte{}
	for name, inodeNumber := range names {
		if data, changed := inodeData[inodeNumber]; changed {
			files[name] = data
		} else {
			files[name] = base.inodes[inodeNumber].durable
		}
	}
	return files, strings.Join(outcomes, ", ")
}

// states calls each for the distinct disk states after the operations advanced so far. It visits every
// combination when there are at most limit, and otherwise the all-lost and all-kept combinations and
// limit random ones. It reports whether it visited every combination.
func (base *powerCutBase) states(random *rand.Rand, limit int, each func(files map[string][]byte, description string)) bool {
	uncertainChanges := base.uncertainChanges(random)
	total := 1
	for _, uncertain := range uncertainChanges {
		if total *= uncertain.options; total > limit {
			total = limit + 1
			break
		}
	}
	seen := map[uint64]bool{}
	visit := func(choice []int) {
		files, description := base.filesAfterChoice(uncertainChanges, choice)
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

func (memory *memoryFileSystem) powerCutBaseAfter(upTo int) *powerCutBase {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	base := newPowerCutBase(memory.initial)
	for _, performed := range memory.operations[:upTo] {
		base.advance(performed)
	}
	return base
}
