package store

import (
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
)

var powerCutLimit = flag.Int("powercutlimit", 512, "the most combinations visited for one prefix of the operations")

// recovered opens the store on a disk state and requires its contents to equal one of the allowed
// models. It then commits one more key, reopens, and requires that model plus the key. It returns the
// file system it opened, whose operations are those of the recovery.
func recovered(files map[string][]byte, allowed []map[string]string) (*memoryFileSystem, error) {
	memory := newMemoryFileSystem(files)
	store, err := openGuarded(memory, "d")
	if err != nil {
		return memory, fmt.Errorf("open: %w", err)
	}
	found, err := contents(store)
	if err != nil {
		return memory, fmt.Errorf("read after open: %w", err)
	}
	matched := slices.IndexFunc(allowed, equalTo(found))
	if matched < 0 {
		message := fmt.Sprintf("the store holds %s which is none of:", short(found))
		for _, model := range allowed {
			message += "\n    " + short(model)
		}
		return memory, errors.New(message)
	}
	recoveryLength := memory.operationCount()
	if err := commitStep(store, step{changes: []change{{key: "~after", value: []byte("recovery")}}}); err != nil {
		return memory, fmt.Errorf("commit after recovery: %w", err)
	}
	again, err := openGuarded(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		return memory, fmt.Errorf("second open: %w", err)
	}
	found, err = contents(again)
	if err != nil {
		return memory, fmt.Errorf("read after second open: %w", err)
	}
	expected := maps.Clone(allowed[matched])
	expected["~after"] = "recovery"
	if !maps.Equal(found, expected) {
		return memory, fmt.Errorf("after one more commit and a reopen the store holds %s, and the model holds %s", short(found), short(expected))
	}
	memory.operations = memory.operations[:recoveryLength]
	return memory, nil
}

// allowedAt returns the models that a power cut after n operations may leave: the model after the
// last acknowledged commit, and the model after the commit that the cut interrupts, if it does.
func allowedAt(commits []acknowledgement, n int) []map[string]string {
	acknowledged := 0
	for acknowledged < len(commits) && commits[acknowledged].ack <= n {
		acknowledged++
	}
	allowed := []map[string]string{{}}
	if acknowledged > 0 {
		allowed[0] = commits[acknowledged-1].after
	}
	if acknowledged < len(commits) && commits[acknowledged].start < n {
		allowed = append(allowed, commits[acknowledged].after)
	}
	return allowed
}

// TestPowerCutPoints cuts the power after every prefix of a workload's operations and checks recovery
// on each disk state the cut could leave. For each state whose recovery changes the disk, it also cuts
// the power after every prefix of that recovery.
func TestPowerCutPoints(t *testing.T) {
	if violations := powerCutPoints(t, func(memory *memoryFileSystem) fileSystem { return memory }, t.Errorf, false, storeScenario); violations > 0 {
		t.Errorf("%d states broke a requirement", violations)
	}
}

// unsynced passes every call through except a file's sync, which it reports as done.
type unsynced struct{ fileSystem }
type unsyncedFile struct{ file }

func (unsyncedFile) Sync() error { return nil }
func (wrapped unsynced) OpenFile(name string, flag int, mode os.FileMode) (file, error) {
	opened, err := wrapped.fileSystem.OpenFile(name, flag, mode)
	return unsyncedFile{opened}, err
}

func (wrapped unsynced) Share(opened file) error {
	return wrapped.fileSystem.Share(opened.(unsyncedFile).file)
}
func (wrapped unsynced) Shared(opened file) bool {
	return wrapped.fileSystem.Shared(opened.(unsyncedFile).file)
}

// TestPowerCutPointsFindLoss requires that the enumeration fails a store whose sync does nothing.
func TestPowerCutPointsFindLoss(t *testing.T) {
	violations := powerCutPoints(t, func(memory *memoryFileSystem) fileSystem { return unsynced{memory} }, t.Logf, true, storeScenario)
	if violations == 0 {
		t.Fatal("the enumeration passed a store whose sync does nothing")
	}
	t.Logf("The enumeration failed %d states of a store whose sync does nothing.", violations)
}

// A powerCutScenario runs a workload on memory through the disk that wrap returns and returns the check of a
// disk that a power cut after n operations left. The check returns the memory it recovered on.
type powerCutScenario func(t *testing.T, seed uint64, memory *memoryFileSystem, disk fileSystem) func(n int, files map[string][]byte) (*memoryFileSystem, error)

// storeScenario checks that a store opens with the contents after the last acknowledged commit or the interrupted one.
func storeScenario(t *testing.T, seed uint64, memory *memoryFileSystem, disk fileSystem) func(int, map[string][]byte) (*memoryFileSystem, error) {
	commits := runClean(t, memory, disk, workload(seed))
	return func(n int, files map[string][]byte) (*memoryFileSystem, error) {
		return recovered(files, allowedAt(commits, n))
	}
}

func powerCutPoints(t *testing.T, wrap func(*memoryFileSystem) fileSystem, report func(string, ...any), stopAtFirst bool, scenario powerCutScenario) int {
	var prefixes, exhaustive, states, nested, violations int
	actions := map[action]int{}
	for seed := uint64(1); seed <= 3; seed++ {
		memory := newMemoryFileSystem(nil)
		check := scenario(t, seed, memory, wrap(memory))
		base := newPowerCutBase(nil)
		for n := 0; n <= len(memory.operations) && !(stopAtFirst && violations > 0); n++ {
			if n > 0 {
				base.advance(memory.operations[n-1])
				actions[memory.operations[n-1].action]++
			}
			fail := func(format string, arguments ...any) {
				if violations++; violations <= 8 {
					last := "the start"
					if n > 0 {
						last = memory.operations[n-1].String()
					}
					report("workload %d, power cut after operation %d of %d (%s): %s", seed, n, len(memory.operations), last, fmt.Sprintf(format, arguments...))
				}
			}
			prefixes++
			all := base.states(rand.New(rand.NewPCG(seed, uint64(n))), *powerCutLimit, func(files map[string][]byte, description string) {
				states++
				after, err := check(n, files)
				if err != nil {
					fail("state [%s]: %v", description, err)
					return
				}
				changes := false
				for _, performed := range after.operations {
					changes = changes || (performed.action != actionSync && performed.action != actionSyncDirectory)
				}
				if !changes {
					return
				}
				second := newPowerCutBase(files)
				for operationIndex, performed := range after.operations {
					second.advance(performed)
					second.states(rand.New(rand.NewPCG(seed, uint64(n*1000+operationIndex))), 16, func(files map[string][]byte, inner string) {
						nested++
						if _, err := check(n, files); err != nil {
							fail("state [%s], then a cut after operation %d of the recovery (%v), state [%s]: %v", description, operationIndex+1, performed, inner, err)
						}
					})
				}
			})
			if all {
				exhaustive++
			}
		}
	}
	t.Logf("The workloads ran these operations: create %d, write %d, truncate %d, sync %d, rename %d, remove %d, directory sync %d.",
		actions[actionCreate], actions[actionWrite], actions[actionTruncate], actions[actionSync], actions[actionRename], actions[actionRemove], actions[actionSyncDirectory])
	t.Logf("The test cut the power after %d prefixes, %d with every combination and %d sampled at %d random combinations. A cut in the workload left %d distinct states, a second cut during recovery left %d, and %d were violations.",
		prefixes, exhaustive, prefixes-exhaustive, *powerCutLimit, states, nested, violations)
	return violations
}
