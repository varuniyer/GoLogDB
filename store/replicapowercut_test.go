package store

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// followerPowerRounds runs a writer on a store that no power cut reaches and a follower of it in parent, which
// cut and restore reach. After each cut the follower must hold at least the sequence number that it printed, and
// after a pull from the stopped writer its directory must verify to the writer's summary.
func followerPowerRounds(t *testing.T, parent string, rounds int, synchronous bool, cut, restore func() error) {
	if synchronous {
		t.Setenv("GOLOGDB_SYNCHRONOUS", "1")
	}
	random := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 2))
	// A directory of its own holds the follower, because an earlier test may have left a store of another history in parent.
	followerDirectory := filepath.Join(parent, "follower")
	if err := os.RemoveAll(followerDirectory); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(followerDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := (disk{}).SyncDirectory(parent); err != nil {
		t.Fatal(err)
	}
	writerDirectory := filepath.Join(t.TempDir(), "writer")
	if err := os.Mkdir(writerDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	model, modelAt, compacting := map[string]string{}, 0, 0
	for round := range rounds {
		running := startWriter(t, writerDirectory, followerDirectory)
		running.waitAcknowledged(t, round)
		time.Sleep(time.Duration(200+random.IntN(1500)) * time.Millisecond)
		if round%2 == 1 {
			select {
			case <-running.compactions:
			default:
			}
			after(running.compactions, random, &compactionTime)
		}
		last := running.stop()
		printed := int(running.followerSequence.Load())
		if synchronous {
			// A synchronous writer prints a commit only after the follower reports it.
			printed = last
		}
		if running.compacting.Load() {
			compacting++
		}
		if err := cut(); err != nil {
			t.Fatalf("round %d: the power cut failed with %v", round, err)
		}
		running.kill(t, last)
		if err := restore(); err != nil {
			t.Fatalf("round %d: the restore failed with %v", round, err)
		}
		follower, err := openGuarded(disk{}, followerDirectory)
		if err != nil {
			t.Fatalf("round %d: the follower fails to open after it printed sequence %d: %v", round, printed, err)
		}
		found, err := contents(follower)
		held := int(follower.sequence)
		if err != nil || held < printed || held > last+1 {
			t.Fatalf("round %d: the writer printed %d, the follower printed %d and holds sequence %d, %v", round, last, printed, held, err)
		}
		// The writer's commit i sets seq to i and takes sequence number i.
		holds := 0
		fmt.Sscan(found["seq"], &holds)
		for modelAt < holds {
			modelAt++
			applyStep(model, writerStep(modelAt))
		}
		if !maps.Equal(found, model) {
			t.Fatalf("round %d: the follower's contents differ from those after commit %d", round, holds)
		}
		follower.Close()
		opened, err := openGuarded(disk{}, writerDirectory)
		if err != nil {
			t.Fatalf("round %d: the writer fails to open: %v", round, err)
		}
		again, err := openGuarded(disk{}, followerDirectory)
		if err != nil {
			t.Fatalf("round %d: the follower fails to open again: %v", round, err)
		}
		if err := pull(opened, again, 1<<20); err != nil {
			t.Fatalf("round %d: the follower cannot catch up: %v", round, err)
		}
		opened.Close()
		again.Close()
		want, err := Verify(writerDirectory)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if got, err := Verify(followerDirectory); err != nil || got != want {
			t.Fatalf("round %d: the follower verifies as %v, %v and the stopped writer as %v", round, got, err, want)
		}
		modelAt, model = 0, map[string]string{}
	}
	t.Logf("%d rounds ran with %d cuts inside a requested compaction, and each follower caught up to a writer that verified alike.", rounds, compacting)
}

// TestFollowerKillOnDisk kills the writer and leaves the power on, so the page cache stays intact.
func TestFollowerKillOnDisk(t *testing.T) {
	nothing := func() error { return nil }
	followerPowerRounds(t, t.TempDir(), 6, false, nothing, nothing)
}

// TestSynchronousKillOnDisk kills the synchronous writer and leaves the power on.
func TestSynchronousKillOnDisk(t *testing.T) {
	nothing := func() error { return nil }
	followerPowerRounds(t, t.TempDir(), 6, true, nothing, nothing)
}
