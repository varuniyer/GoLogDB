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

func (observed observedFileSystem) OpenFile(name string, flag int, mode os.FileMode) (file, error) {
	observed.before("open")
	opened, err := observed.fileSystem.OpenFile(name, flag, mode)
	if err != nil {
		return nil, err
	}
	return observedFile{opened, observed.before}, nil
}

func (observed observedFileSystem) Share(opened file) error {
	return observed.fileSystem.Share(opened.(observedFile).file)
}

func (observed observedFileSystem) Shared(opened file) bool {
	return observed.fileSystem.Shared(opened.(observedFile).file)
}

func (observed observedFileSystem) ReadDirectory(directory string) ([]string, error) {
	observed.before("readdir")
	return observed.fileSystem.ReadDirectory(directory)
}

func (observed observedFile) Read(to []byte) (int, error) {
	observed.before("read")
	return observed.file.Read(to)
}

func (observed observedFile) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekEnd {
		observed.before("seek-end")
	} else {
		observed.before("seek")
	}
	return observed.file.Seek(offset, whence)
}

// entriesOf returns every entry of a store with its version.
func entriesOf(store *Store) (entries []Entry, err error) {
	err = store.View(func(reader Reader) (err error) {
		entries, _, err = reader.Scan(Range{}, false, math.MaxInt)
		return err
	})
	return entries, err
}

// TestBackupBetweenCalls runs one step of a workload, a commit, a checkpoint, or a reopen, between each two
// calls that a backup makes to the source. The backup must succeed and hold what the source held when the
// backup took the size of its last segment.
func TestBackupBetweenCalls(t *testing.T) {
	runs := 0
	for seed := uint64(1); seed <= 3; seed++ {
		steps := workload(seed)
		// The states of a run without a backup, by sequence number, are what a backup may hold.
		clean := newMemoryFileSystem(nil)
		store, err := openOn(clean, "d")
		if err != nil {
			t.Fatal(err)
		}
		states := map[uint64][]Entry{}
		for i, workloadStep := range steps {
			if store, err = runStep(store, clean, workloadStep); err != nil && err != errCondition {
				t.Fatalf("step %d: %v", i, err)
			}
			if states[store.sequence], err = entriesOf(store); err != nil {
				t.Fatal(err)
			}
		}
		for i, workloadStep := range steps {
			// A run with the step at call -1 counts the calls. Each later run puts the step before one call.
			for point, calls := -1, 0; point < calls || point == -1; point++ {
				memory := newMemoryFileSystem(nil)
				store, err := openOn(memory, "d")
				if err != nil {
					t.Fatal(err)
				}
				for _, earlier := range steps[:i] {
					if store, err = runStep(store, memory, earlier); err != nil && err != errCondition {
						t.Fatal(err)
					}
				}
				seen, sequenceAtSize, taken := 0, uint64(0), false
				source := observedFileSystem{memory, func(name string) {
					if seen == point {
						store, _ = runStep(store, memory, workloadStep)
					}
					seen++
					// Each listing starts an attempt, and the first seek to the end of the segment takes its size.
					if name == "readdir" {
						taken = false
					} else if name == "seek-end" && !taken {
						sequenceAtSize, taken = store.sequence, true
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
// the power cut leaves may hold the temporary file, and one that holds the tree must verify and equal the
// backup that the command returns. Once the backup has returned, every state must hold the tree.
func TestBackupPowerCut(t *testing.T) {
	prefixes, states, violations := 0, 0, 0
	for seed := uint64(1); seed <= 3; seed++ {
		steps := workload(seed)
		for i := 0; i <= len(steps); i += 3 {
			memory := newMemoryFileSystem(nil)
			store, err := openOn(memory, "d")
			if err != nil {
				t.Fatal(err)
			}
			for _, earlier := range steps[:i] {
				if store, err = runStep(store, memory, earlier); err != nil && err != errCondition {
					t.Fatal(err)
				}
			}
			destination := newMemoryFileSystem(nil)
			summary, err := backupOn(memory, destination, "d", "b")
			if err != nil {
				t.Fatal(err)
			}
			final, returned := destination.volatile(), len(destination.operations)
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
					_, held := files[treeName]
					if n == returned && !held {
						fail("the backup returned and the power cut lost the tree")
					}
					for name := range files {
						if _, expected := final[name]; !expected && name != treeName+".tmp" {
							fail("the directory holds %s", name)
						}
					}
					if held {
						if got, err := verifyOn(newMemoryFileSystem(files), "d", treeName); err != nil || got != summary {
							fail("the store verifies as %v, %v and the backup is %v", got, err, summary)
						}
					}
				})
			}
		}
	}
	t.Logf("The test cut the power after %d prefixes of the backups' operations, which left %d distinct states, and %d were violations.", prefixes, states, violations)
}
