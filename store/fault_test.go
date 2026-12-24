package store

import (
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// An injectedFault is a fault for the calls of one name, with a label for the test's output.
type injectedFault struct {
	name  string
	label string
	fault fault
}

// injections holds three faults of a write, two of a rename, and one of every other call that
// reaches the disk.
var injections = []injectedFault{
	{"write", "EIO on write", fault{err: errDiskFault}},
	{"write", "short write", fault{err: io.ErrShortWrite, keepsHalf: true}},
	{"write", "ENOSPC on write", fault{err: errNoSpace}},
	{"sync", "EIO on fsync", fault{err: errDiskFault}},
	{"rename", "EIO on rename", fault{err: errDiskFault}},
	{"rename", "EIO on a rename that took effect", fault{err: errDiskFault, applied: true}},
	{"syncdir", "EIO on directory sync", fault{err: errDiskFault}},
	{"truncate", "EIO on truncate", fault{err: errDiskFault}},
	{"open", "EIO on open", fault{err: errDiskFault}},
	{"remove", "EIO on remove", fault{err: errDiskFault}},
	{"read", "EIO on read", fault{err: errDiskFault}},
	{"readat", "EIO on positioned read", fault{err: errDiskFault}},
	{"readdir", "EIO on directory read", fault{err: errDiskFault}},
}

// runFaulted runs a workload on a disk that injects faults and returns each broken requirement. The
// store must refuse every commit after a failed write or sync of its log, sync no file again after
// a failed sync of it, and keep each acknowledged commit through a restart and through a power cut.
func runFaulted(memory *memoryFileSystem, steps []step, seed uint64) []string {
	var violations []string
	violate := func(format string, arguments ...any) {
		violations = append(violations, fmt.Sprintf(format, arguments...))
	}
	// allowed holds every model that the commits so far could leave. An uncertain commit, which wrote
	// to the disk and returned an error, is applied in one copy of each model.
	allowed := []map[string]string{{}}
	var store *Store
	open := func() {
		for range 3 {
			var err error
			memory.restarted()
			if store, err = openGuarded(memory, "d"); err == nil {
				return
			} else if strings.Contains(err.Error(), "panicked") {
				violate("%v", err)
			}
		}
		store = nil
	}
	open()
	mustRefuse, anySyncFailed, uncertain := false, false, 0
	for i, workloadStep := range steps {
		if store == nil {
			if open(); store == nil {
				continue
			}
			mustRefuse = false
		}
		triggered, writes := len(memory.triggered), memory.counts["write"]
		switch workloadStep.name {
		case "checkpoint":
			store.Checkpoint()
		case "reopen":
			if anySyncFailed {
				// A process that restarts after a failed sync reads the unsynced bytes back from the page
				// cache, which the allowed models leave out, so this run ends here.
				goto verify
			}
			store.Close()
			open()
			mustRefuse = false
			continue
		case "commit":
			err := commitStep(store, workloadStep)
			acknowledged := err == nil
			if acknowledged && mustRefuse {
				violate("step %d: the store acknowledged a commit after a write or sync of its log failed", i)
			}
			if err != nil && memory.counts["write"] > writes {
				// Each uncertain commit doubles the allowed models, so the run ends at the seventh.
				if uncertain++; uncertain > 6 {
					return append(violations, "more than six commits wrote to the disk and returned an error")
				}
				if found, readErr := contents(store); readErr == nil && !slices.ContainsFunc(allowed, equalTo(found)) {
					violate("step %d: the store returned the error %q for a commit that it applied and serves", i, err)
					acknowledged = true
				} else {
					for _, model := range allowed {
						applied := maps.Clone(model)
						applyStep(applied, workloadStep)
						allowed = append(allowed, applied)
					}
				}
			}
			if acknowledged {
				for _, model := range allowed {
					applyStep(model, workloadStep)
				}
			}
		}
		for _, faultCall := range memory.triggered[triggered:] {
			if faultCall.isLog && (faultCall.name == "write" || faultCall.name == "sync") && workloadStep.name == "commit" {
				mustRefuse = true
			}
			anySyncFailed = anySyncFailed || faultCall.name == "sync"
		}
		if found, err := contents(store); err == nil && !slices.ContainsFunc(allowed, equalTo(found)) {
			violate("step %d (%s): the running store holds %s", i, workloadStep.name, short(found))
		}
		savedInjection := memory.inject
		memory.inject = nil
		if _, err := recovered(memory.volatile(), allowed); err != nil {
			violate("step %d (%s), then a restart without a power cut: %v", i, workloadStep.name, err)
		}
		memory.powerCutBaseAfter(len(memory.operations)).states(rand.New(rand.NewPCG(seed, uint64(i))), 4, func(files map[string][]byte, description string) {
			if _, err := recovered(files, allowed); err != nil {
				violate("step %d (%s), then a power cut that leaves [%s]: %v", i, workloadStep.name, description, err)
			}
		})
		memory.inject = savedInjection
	}
verify:
	memory.inject = nil
	if len(memory.retried) > 0 {
		violate("the store synced %v again after a sync of that file failed", memory.retried)
	}
	if _, err := recovered(memory.volatile(), allowed); err != nil {
		violate("after a restart without a power cut: %v", err)
	}
	memory.powerCutBaseAfter(len(memory.operations)).states(rand.New(rand.NewPCG(seed, 3)), 24, func(files map[string][]byte, description string) {
		if _, err := recovered(files, allowed); err != nil {
			violate("after a power cut that leaves [%s]: %v", description, err)
		}
	})
	return violations
}

// TestFaultInjection injects each fault at every call of its name in turn, once as a single failure
// and once as a failure of that call and every later call of the name.
func TestFaultInjection(t *testing.T) {
	steps := workload(1)
	counting := newMemoryFileSystem(nil)
	if violations := runFaulted(counting, steps, 0); len(violations) > 0 {
		t.Fatalf("the run without faults fails: %v", violations)
	}
	points, failed := 0, map[string][]string{}
	for _, injection := range injections {
		for _, repeating := range []bool{false, true} {
			label := injection.label
			if repeating {
				label += " (that call and every later one)"
			}
			injectionPoints := 0
			for index := range counting.counts[injection.name] {
				memory := newMemoryFileSystem(nil)
				injected := injection.fault
				memory.inject = func(faultCall call) *fault {
					if faultCall.name == injection.name && (faultCall.index == index || (repeating && faultCall.index > index)) {
						return &injected
					}
					return nil
				}
				injectionPoints++
				for _, violation := range runFaulted(memory, steps, uint64(index)) {
					failed[label] = append(failed[label], fmt.Sprintf("at %s call %d: %s", injection.name, index, violation))
				}
			}
			points += injectionPoints
			t.Logf("%s ran at %d fault points with %d violations.", label, injectionPoints, len(failed[label]))
		}
	}
	for _, label := range slices.Sorted(maps.Keys(failed)) {
		t.Errorf("%s: %d violations, of which the first is: %s", label, len(failed[label]), failed[label][0])
	}
	t.Logf("The test injected a fault at %d points in all.", points)
}
