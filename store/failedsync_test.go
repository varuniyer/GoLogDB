package store

import (
	"math/rand/v2"
	"testing"
)

// TestRestartAfterFailedSync restarts the process after a failed sync, so the new process reads the
// unsynced record back from the page cache and commits after it. After a power cut, the store must
// refuse to open or hold every acknowledged commit.
func TestRestartAfterFailedSync(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	put := func(key, value string) error {
		return commitStep(store, step{changes: []change{{key: key, value: []byte(value)}}})
	}
	if err := put("a", "acknowledged before the failure"); err != nil {
		t.Fatal(err)
	}
	memory.inject = func(faultCall call) *fault {
		if faultCall.name == "sync" {
			return &fault{err: errDiskFault}
		}
		return nil
	}
	if put("b", "its sync fails") == nil {
		t.Fatal("the store acknowledged a commit whose sync failed")
	}
	if put("refused", "after the failure") == nil {
		t.Fatal("the store acknowledged a commit after a failed sync")
	}
	memory.inject = nil
	memory.restarted()
	if store, err = openOn(memory, "d"); err != nil {
		t.Fatal(err)
	}
	if err := put("c", "acknowledged after the restart"); err != nil {
		t.Fatal(err)
	}
	opened, refused, lost := 0, 0, 0
	memory.powerCutBaseAfter(len(memory.operations)).states(rand.New(rand.NewPCG(1, 1)), 4096, func(files map[string][]byte, description string) {
		after, err := openGuarded(newMemoryFileSystem(files), "d")
		if err != nil {
			refused++
			return
		}
		found, _ := contents(after)
		if opened++; found["a"] == "" || found["c"] == "" {
			if lost++; lost == 1 {
				t.Errorf("after a power cut that leaves [%s] the store opens and holds %s", description, short(found))
			}
		}
	})
	t.Logf("%d states open with every acknowledged commit, %d states are refused as damaged, and %d states open with an acknowledged commit missing.", opened-lost, refused, lost)
}
