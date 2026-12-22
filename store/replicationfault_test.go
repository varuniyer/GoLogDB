package store

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
)

// primaryStates returns the contents of a workload's primary by sequence number, after each of its steps.
func primaryStates(t *testing.T, seed uint64) map[uint64]map[string]string {
	t.Helper()
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	states := map[uint64]map[string]string{0: {}}
	for i, workloadStep := range workload(seed) {
		if store, err = runStep(store, memory, workloadStep); err != nil && err != errCondition {
			t.Fatalf("step %d: %v", i, err)
		}
		if states[store.sequence], err = contents(store); err != nil {
			t.Fatal(err)
		}
	}
	return states
}

// A followedRun is a workload on a primary with a pull into a follower after each step. A follower that
// a pull fails restarts on the disk it left, which is the process that a crash ends and a supervisor starts again.
type followedRun struct {
	primaryDisk *memoryFileSystem
	primary     *Store
}

// checkFollower requires a follower to hold the primary's contents at one sequence number, and returns
// the problem or an empty string. A failed read says nothing about the follower's state.
func checkFollower(store *Store, states map[uint64]map[string]string) string {
	found, err := contents(store)
	if err != nil {
		// A fault of the disk's reads fails this reading too, and the next restart reads again.
		return ""
	}
	if want, held := states[store.sequence]; !held || !maps.Equal(found, want) {
		return fmt.Sprintf("the follower holds %s at sequence %d, which matches no state the primary held", short(found), store.sequence)
	}
	return ""
}

// runPrimary opens a primary on a disk of its own and runs a workload's steps on it. It calls after once per
// step and stops when after returns false or when violate has reported the primary's failure.
func runPrimary(seed uint64, run *followedRun, violate func(string, ...any), after func(step int) bool) {
	*run = followedRun{primaryDisk: newMemoryFileSystem(nil)}
	var err error
	if run.primary, err = openOn(run.primaryDisk, "d"); err != nil {
		violate("the primary does not open: %v", err)
		return
	}
	for i, workloadStep := range workload(seed) {
		if run.primary, err = runStep(run.primary, run.primaryDisk, workloadStep); err != nil && err != errCondition {
			violate("step %d: the primary returned %v", i, err)
			return
		}
		if !after(i) {
			return
		}
	}
}

// followWorkload runs a workload on a primary and a follower on followerDisk, and reports each broken
// requirement. The follower must end equal to the primary after a restart and a last pull.
func followWorkload(seed uint64, followerDisk *memoryFileSystem, most int, states map[uint64]map[string]string, violate func(string, ...any)) {
	var run followedRun
	var err error
	var follower *Store
	restart := func(when string) {
		for range 3 {
			followerDisk.restarted()
			if follower, err = openGuarded(followerDisk, "f"); err == nil {
				if problem := checkFollower(follower, states); problem != "" {
					violate("%s: after a restart %s", when, problem)
				}
				return
			}
		}
		follower = nil
	}
	restart("the start")
	runPrimary(seed, &run, violate, func(i int) bool {
		if follower == nil {
			restart(fmt.Sprintf("step %d", i))
		}
		if follower == nil {
			return true
		}
		if err := pull(run.primary, follower, most); err != nil {
			restart(fmt.Sprintf("step %d, after the pull returned %v", i, err))
		} else if problem := checkFollower(follower, states); problem != "" || follower.sequence != run.primary.sequence {
			violate("step %d: after a pull %s, and the primary is at sequence %d", i, problem, run.primary.sequence)
		}
		return true
	})
	followerDisk.inject = nil
	restart("the end")
	if follower == nil {
		violate("the follower does not open at the end")
		return
	}
	if err := pull(run.primary, follower, most); err != nil {
		violate("the last pull returned %v", err)
	}
	want, _ := contents(run.primary)
	if got, _ := contents(follower); !maps.Equal(got, want) || follower.sequence != run.primary.sequence {
		violate("the follower ends with %s at sequence %d and the primary with %s at %d", short(got), follower.sequence, short(want), run.primary.sequence)
	}
	return
}

// TestFollowerFaultInjection fails each call of a follower's disk in turn, once and then for every later call of
// its name, and requires that the follower holds only states that the primary held and that it
// catches up after a restart.
func TestFollowerFaultInjection(t *testing.T) {
	const seed, most = 1, 150
	states := primaryStates(t, seed)
	counting := newMemoryFileSystem(nil)
	followWorkload(seed, counting, most, states, func(format string, arguments ...any) { t.Fatalf("the run without faults: "+format, arguments...) })
	points, failed := 0, map[string][]string{}
	for _, injection := range injections {
		for _, repeating := range []bool{false, true} {
			label := injection.label
			if repeating {
				label += " (that call and every later one)"
			}
			// The reads of a follower's values are many, so every fifth one of them takes a fault.
			pointSpacing := 1
			if injection.name == "read" || injection.name == "readat" {
				pointSpacing = 5
			}
			for index := 0; index < counting.counts[injection.name]; index += pointSpacing {
				memory := newMemoryFileSystem(nil)
				injected := injection.fault
				memory.inject = func(faultCall call) *fault {
					if faultCall.name == injection.name && (faultCall.index == index || (repeating && faultCall.index > index)) {
						return &injected
					}
					return nil
				}
				points++
				followWorkload(seed, memory, most, states, func(format string, arguments ...any) {
					failed[label] = append(failed[label], fmt.Sprintf("at %s call %d: %s", injection.name, index, fmt.Sprintf(format, arguments...)))
				})
			}
		}
	}
	for _, label := range slices.Sorted(maps.Keys(failed)) {
		t.Errorf("%s: %d violations, of which the first is: %s", label, len(failed[label]), failed[label][0])
	}
	t.Logf("The test injected a fault at %d points of the follower's disk.", points)
}

// TestFollowerPowerCutPoints cuts the power after every prefix of a follower's disk operations. Each state
// that a power cut can leave must open as a follower at a state of the primary, and the follower must then catch up.
func TestFollowerPowerCutPoints(t *testing.T) {
	if violations := powerCutPoints(t, func(memory *memoryFileSystem) fileSystem { return memory }, t.Errorf, false, followerScenario); violations > 0 {
		t.Errorf("%d states broke a requirement", violations)
	}
}

// TestFollowerPowerCutPointsFindLoss requires that the enumeration fails a follower whose sync does nothing.
func TestFollowerPowerCutPointsFindLoss(t *testing.T) {
	if violations := powerCutPoints(t, func(memory *memoryFileSystem) fileSystem { return unsynced{memory} }, t.Logf, true, followerScenario); violations == 0 {
		t.Fatal("the enumeration passed a follower whose sync does nothing")
	}
}

// followerScenario runs a workload on a primary and a follower and checks that a follower disk which a power cut left
// opens at a state of the primary and catches up to the primary's last commit.
func followerScenario(t *testing.T, seed uint64, memory *memoryFileSystem, disk fileSystem) func(int, map[string][]byte) (*memoryFileSystem, error) {
	states := primaryStates(t, seed)
	violate := func(format string, arguments ...any) { t.Fatalf("the run without a power cut: "+format, arguments...) }
	follower, err := openOn(disk, "f")
	if err != nil {
		violate("the follower does not open: %v", err)
	}
	var run followedRun
	runPrimary(seed, &run, violate, func(step int) bool {
		if err := pull(run.primary, follower, 150); err != nil {
			violate("step %d: the pull returned %v", step, err)
		}
		return true
	})
	return func(n int, files map[string][]byte) (*memoryFileSystem, error) {
		recoveredDisk := newMemoryFileSystem(files)
		recoveredFollower, err := openGuarded(recoveredDisk, "f")
		if err != nil {
			return recoveredDisk, fmt.Errorf("open: %w", err)
		}
		if problem := checkFollower(recoveredFollower, states); problem != "" {
			return recoveredDisk, errors.New(problem)
		}
		// The catch-up runs on a copy and the result is an empty disk, so a second power cut during the open is left to
		// TestPowerCutPoints, whose store opens the same way.
		caughtUp, err := openGuarded(newMemoryFileSystem(recoveredDisk.volatile()), "f")
		if err != nil {
			return recoveredDisk, fmt.Errorf("second open: %w", err)
		}
		if err := pull(run.primary, caughtUp, 150); err != nil {
			return recoveredDisk, fmt.Errorf("the follower cannot catch up: %w", err)
		}
		if want, _ := contents(run.primary); !maps.Equal(mustContents(caughtUp), want) {
			return recoveredDisk, errors.New("the follower ends unlike the primary")
		}
		return newMemoryFileSystem(nil), nil
	}
}

func mustContents(store *Store) map[string]string {
	found, _ := contents(store)
	return found
}
