package store

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
)

// TestBackupFaults fails each call of a backup in turn on the source and on the destination, alone and with every
// later call of its name, and on the destination again with every removal failing. A failed backup leaves its
// destination empty, or a temporary tree or a verifying store when a removal failed, and the source commits.
func TestBackupFaults(t *testing.T) {
	steps := workload(1)
	points, failures := 0, 0
	for _, upTo := range []int{len(steps) / 2, len(steps)} {
		prepare := func() (*memoryFileSystem, *Store) {
			memory := newMemoryFileSystem(nil)
			store, err := openOn(memory, "d")
			if err != nil {
				t.Fatal(err)
			}
			for _, workloadStep := range steps[:upTo] {
				if store, err = runStep(store, memory, workloadStep); err != nil && err != errCondition {
					t.Fatal(err)
				}
			}
			return memory, store
		}
		memory, store := prepare()
		if _, err := contents(store); err != nil {
			t.Fatal(err)
		}
		counting, baseline := newMemoryFileSystem(nil), maps.Clone(memory.counts)
		if _, err := backupOn(memory, counting, "d", "b"); err != nil {
			t.Fatal(err)
		}
		for _, onSource := range []bool{true, false} {
			for _, injection := range injections {
				called := counting.counts[injection.name]
				if onSource {
					called = memory.counts[injection.name] - baseline[injection.name]
				}
				for _, variant := range []string{"alone", "repeating", "with failing removals"} {
					repeating, removalsFail := variant == "repeating", variant == "with failing removals"
					if removalsFail && onSource {
						continue
					}
					for index := range called {
						source, store := prepare()
						before, err := contents(store)
						if err != nil {
							t.Fatal(err)
						}
						destination := newMemoryFileSystem(nil)
						target, first := destination, index
						if onSource {
							target, first = source, source.counts[injection.name]+index
						}
						injected := injection.fault
						target.inject = func(faultCall call) *fault {
							if faultCall.name == injection.name && (faultCall.index == first || (repeating && faultCall.index > first)) {
								return &injected
							}
							if removalsFail && faultCall.name == "remove" {
								return &fault{err: errDiskFault}
							}
							return nil
						}
						operations := len(source.operations)
						_, err = backupOn(source, destination, "d", "b")
						target.inject = nil
						points++
						fail := func(format string, arguments ...any) {
							if failures++; failures <= 8 {
								t.Errorf("%s: %s", fmt.Sprintf("%s on the %s, call %d of its name, %s, after %d steps", injection.label, map[bool]string{true: "source", false: "destination"}[onSource], index, variant, upTo), fmt.Sprintf(format, arguments...))
							}
						}
						files := destination.volatile()
						if err == nil {
							fail("the backup returned nil")
						}
						if err != nil && !removalsFail && len(files) > 0 {
							fail("the backup failed with %v and the destination holds %v", err, slices.Sorted(maps.Keys(files)))
						}
						for name := range files {
							if _, isValues := valueNumber(name); !isValues && name != treeName && name != temporaryTreeName && !strings.HasSuffix(name, ".log") {
								fail("the destination holds %s", name)
							}
						}
						if _, held := files[treeName]; held {
							if _, verifyErr := verifyOn(newMemoryFileSystem(files), "b", treeName); verifyErr != nil {
								fail("the store of a failed backup fails verify with %v", verifyErr)
							}
						}
						if len(source.operations) != operations {
							fail("the backup changed the source disk")
						}
						if err := commitStep(store, step{changes: []change{{key: "~after", value: []byte("backup")}}}); err != nil {
							fail("a commit after the backup failed with %v", err)
							continue
						}
						store.Close()
						again, err := openGuarded(newMemoryFileSystem(source.volatile()), "d")
						if err != nil {
							fail("the open after the backup failed with %v", err)
							continue
						}
						expected := maps.Clone(before)
						expected["~after"] = "backup"
						if found, err := contents(again); err != nil || !maps.Equal(found, expected) {
							fail("after a commit and a reopen the source holds %s, %v and the model holds %s", short(found), err, short(expected))
						}
					}
				}
			}
		}
	}
	t.Logf("A fault ran at %d points of a backup with %d violations.", points, failures)
}
