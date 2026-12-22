package store

import (
	"math/rand/v2"
	"testing"
)

// TestKillThenPowerCut stops the process after every prefix of a workload's operations, which
// leaves every operation in the page cache, restarts the store on that disk, and cuts the power after
// every prefix of the restart's own operations.
func TestKillThenPowerCut(t *testing.T) {
	steps := workload(1)
	whole := newMemoryFileSystem(nil)
	commits := runClean(t, whole, whole, steps)
	states, violations := 0, 0
	for n := 1; n <= len(whole.operations); n++ {
		memory := newMemoryFileSystem(nil)
		memory.cutting, memory.cutAt = true, n
		if store, err := openOn(memory, "d"); err == nil {
			for _, workloadStep := range steps {
				if store, err = runStep(store, memory, workloadStep); err != nil && err != errCondition {
					break
				}
			}
		}
		memory.cutting, memory.stopped = false, false
		memory.restarted()
		if _, err := openGuarded(memory, "d"); err != nil {
			t.Errorf("stopped after operation %d (%v): the restart fails: %v", n, whole.operations[n-1], err)
			continue
		}
		for operationCount := n; operationCount <= len(memory.operations); operationCount++ {
			memory.powerCutBaseAfter(operationCount).states(rand.New(rand.NewPCG(uint64(n), uint64(operationCount))), 64, func(files map[string][]byte, description string) {
				states++
				if _, err := recovered(files, allowedAt(commits, n)); err != nil {
					if violations++; violations <= 4 {
						t.Errorf("stopped after operation %d (%v), restarted, power cut after %d operations of the restart, state [%s]: %v", n, whole.operations[n-1], operationCount-n, description, err)
					}
				}
			})
		}
	}
	t.Logf("The test stopped the store at %d operations, and a power cut during the restart left %d distinct states with %d violations.", len(whole.operations), states, violations)
}
