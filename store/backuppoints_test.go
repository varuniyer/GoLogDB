package store

import (
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"reflect"
	"testing"
)

// An observedFileSystem calls before ahead of each call that reaches the disk through it, passing the call's
// name, or seek-end for a seek to the end of a file. A test steps a store there, between two calls of a backup.
type observedFileSystem struct {
	fileSystem
	before func(name string)
}

type observedFile struct {
	file
	before func(name string)
}

func (h observedFileSystem) OpenFile(name string, flag int, mode os.FileMode) (file, error) {
	h.before("open")
	opened, err := h.fileSystem.OpenFile(name, flag, mode)
	if err != nil {
		return nil, err
	}
	return observedFile{opened, h.before}, nil
}

func (h observedFileSystem) ReadDirectory(directory string) ([]string, error) {
	h.before("readdir")
	return h.fileSystem.ReadDirectory(directory)
}

func (f observedFile) Read(to []byte) (int, error) {
	f.before("read")
	return f.file.Read(to)
}

func (f observedFile) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekEnd {
		f.before("seek-end")
	} else {
		f.before("seek")
	}
	return f.file.Seek(offset, whence)
}

// entriesOf returns every entry of a store with its version.
func entriesOf(s *Store) (entries []Entry, err error) {
	err = s.View(func(r Reader) (err error) {
		entries, _, err = r.Scan(Range{}, false, math.MaxInt)
		return err
	})
	return entries, err
}

// TestBackupBetweenCalls runs one step of a workload, a commit that may start a compaction, a requested
// compaction, or a reopen, between each two calls that a backup makes to the source. The backup must succeed
// and hold what the source held when the backup took the size of its segment.
func TestBackupBetweenCalls(t *testing.T) {
	runs := 0
	for seed := uint64(1); seed <= 3; seed++ {
		steps := workload(seed)
		// The states of a run without a backup, by sequence number, are what a backup may hold.
		clean := newMemoryFileSystem(nil)
		s, err := openOn(clean, "d")
		if err != nil {
			t.Fatal(err)
		}
		states := map[uint64][]Entry{}
		for i, workloadStep := range steps {
			if s, err = runStep(s, clean, workloadStep); err != nil && err != errCondition {
				t.Fatalf("step %d: %v", i, err)
			}
			if states[s.sequence], err = entriesOf(s); err != nil {
				t.Fatal(err)
			}
		}
		for i, workloadStep := range steps {
			// A run with the step at call -1 counts the calls. Each later run puts the step before one call.
			for point, calls := -1, 0; point < calls || point == -1; point++ {
				memory := newMemoryFileSystem(nil)
				s, err := openOn(memory, "d")
				if err != nil {
					t.Fatal(err)
				}
				for _, earlier := range steps[:i] {
					if s, err = runStep(s, memory, earlier); err != nil && err != errCondition {
						t.Fatal(err)
					}
				}
				seen, sequenceAtSize, taken := 0, uint64(0), false
				source := observedFileSystem{memory, func(name string) {
					if seen == point {
						s, _ = runStep(s, memory, workloadStep)
					}
					seen++
					// Each listing starts an attempt, and the first seek to the end of the segment takes its size.
					if name == "readdir" {
						taken = false
					} else if name == "seek-end" && !taken {
						sequenceAtSize, taken = s.sequence, true
					}
				}}
				destination := newMemoryFileSystem(nil)
				summary, err := backupOn(source, destination, "d", "b")
				if point == -1 {
					calls = seen
				}
				where := fmt.Sprintf("workload %d, step %d (%s) before call %d of %d", seed, i, workloadStep.name, point, calls)
				if err != nil {
					t.Fatalf("%s: %v", where, err)
				}
				runs++
				restoredStore, err := openGuarded(newMemoryFileSystem(destination.volatile()), "b")
				if err != nil {
					t.Fatalf("%s: %v", where, err)
				}
				found, err := entriesOf(restoredStore)
				if err != nil || summary.Sequence != sequenceAtSize || restoredStore.sequence != sequenceAtSize || !reflect.DeepEqual(found, states[sequenceAtSize]) {
					t.Fatalf("%s: the backup has sequence %d, the store had %d when the backup took its size, and the restored store holds %d entries at sequence %d against %d entries of that sequence, %v", where, summary.Sequence, sequenceAtSize, len(found), restoredStore.sequence, len(states[sequenceAtSize]), err)
				}
			}
		}
	}
	t.Logf("%d backups ran, each with one step of the workload before a different call of the backup.", runs)
}

// TestBackupPowerCut cuts the power after each operation that a backup writes to its destination. A state that
// the power cut leaves may hold the temporary file, and a file under the segment's name must verify and equal the
// backup that the command returns. Once the backup has returned, every state must hold that file.
func TestBackupPowerCut(t *testing.T) {
	prefixes, states, violations := 0, 0, 0
	for seed := uint64(1); seed <= 3; seed++ {
		steps := workload(seed)
		for i := 0; i <= len(steps); i += 3 {
			memory := newMemoryFileSystem(nil)
			s, err := openOn(memory, "d")
			if err != nil {
				t.Fatal(err)
			}
			for _, earlier := range steps[:i] {
				if s, err = runStep(s, memory, earlier); err != nil && err != errCondition {
					t.Fatal(err)
				}
			}
			destination := newMemoryFileSystem(nil)
			summary, err := backupOn(memory, destination, "d", "b")
			if err != nil {
				t.Fatal(err)
			}
			final, returned := fmt.Sprintf("%08d.log", summary.Segment), len(destination.operations)
			base := newPowerCutBase(nil)
			for n := 0; n <= returned; n++ {
				if n > 0 {
					base.advance(destination.operations[n-1])
				}
				prefixes++
				base.states(rand.New(rand.NewPCG(seed, uint64(i*1000+n))), 64, func(files map[string][]byte, description string) {
					states++
					fail := func(format string, arguments ...any) {
						if violations++; violations <= 8 {
							t.Errorf("workload %d, %d steps, power cut after operation %d of %d, state [%s]: %s", seed, i, n, returned, description, fmt.Sprintf(format, arguments...))
						}
					}
					for name, data := range files {
						if name == final {
							if got, err := verifyOn(newMemoryFileSystem(map[string][]byte{name: data}), "d"); err != nil || got != summary {
								fail("%s holds %d bytes that verify as %v, %v and the backup is %v", name, len(data), got, err, summary)
							}
						} else if name != final+".tmp" {
							fail("the directory holds %s", name)
						}
					}
					if _, held := files[final]; n == returned && !held {
						fail("the backup returned and the power cut lost %s", final)
					}
				})
			}
		}
	}
	t.Logf("The test cut the power after %d prefixes of the backups' operations, which left %d distinct states, and %d were violations.", prefixes, states, violations)
}
