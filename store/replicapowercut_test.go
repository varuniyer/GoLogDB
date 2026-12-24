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

// replicaPowerRounds runs a writer on a store that no power cut reaches and a replica of it in parent, which
// cut and restore reach. After each cut the replica must hold at least the sequence number that it printed, and
// after a pull from the stopped writer it must hold the writer's keys and sequence number.
func replicaPowerRounds(t *testing.T, parent string, rounds int, synchronous bool, cut, restore func() error) {
	if synchronous {
		t.Setenv("GOLOGDB_SYNCHRONOUS", "1")
	}
	random := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 2))
	// A directory of its own holds the replica, because an earlier test may have left a store of another history in parent.
	replicaDirectory := filepath.Join(parent, "replica")
	if err := os.RemoveAll(replicaDirectory); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(replicaDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := (disk{}).SyncDirectory(parent); err != nil {
		t.Fatal(err)
	}
	writerDirectory := filepath.Join(t.TempDir(), "writer")
	if err := os.Mkdir(writerDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	model, modelAt, checkpointing := map[string]string{}, 0, 0
	for round := range rounds {
		running := startWriter(t, writerDirectory, replicaDirectory)
		running.waitAcknowledged(t, round)
		time.Sleep(time.Duration(200+random.IntN(1500)) * time.Millisecond)
		if round%2 == 1 {
			select {
			case <-running.checkpoints:
			default:
			}
			after(running.checkpoints, random, &checkpointTime)
		}
		last := running.stop()
		printed := int(running.replicaSequence.Load())
		if synchronous {
			// A synchronous writer prints a commit only after the replica reports it.
			printed = last
		}
		if running.checkpointing.Load() {
			checkpointing++
		}
		if err := cut(); err != nil {
			t.Fatalf("round %d: the power cut failed with %v", round, err)
		}
		running.kill(t, last)
		if err := restore(); err != nil {
			t.Fatalf("round %d: the restore failed with %v", round, err)
		}
		replica, err := openGuarded(disk{}, replicaDirectory)
		if err != nil {
			t.Fatalf("round %d: the replica fails to open after it printed sequence %d: %v", round, printed, err)
		}
		found, err := contents(replica)
		held := int(replica.sequence)
		if err != nil || held < printed || held > last+1 {
			t.Fatalf("round %d: the writer printed %d, the replica printed %d and holds sequence %d, %v", round, last, printed, held, err)
		}
		// The writer's commit i sets seq to i and takes sequence number i.
		holds := 0
		fmt.Sscan(found["seq"], &holds)
		for modelAt < holds {
			modelAt++
			applyStep(model, writerStep(modelAt))
		}
		if !maps.Equal(found, model) {
			t.Fatalf("round %d: the replica's contents differ from those after commit %d", round, holds)
		}
		replica.Close()
		opened, err := openGuarded(disk{}, writerDirectory)
		if err != nil {
			t.Fatalf("round %d: the writer fails to open: %v", round, err)
		}
		again, err := openGuarded(disk{}, replicaDirectory)
		if err != nil {
			t.Fatalf("round %d: the replica fails to open again: %v", round, err)
		}
		if err := pull(opened, again, 1<<20); err != nil {
			t.Fatalf("round %d: the replica cannot catch up: %v", round, err)
		}
		caughtUp, err := contents(again)
		if writers, writerErr := contents(opened); err != nil || writerErr != nil || !maps.Equal(caughtUp, writers) {
			t.Fatalf("round %d: the replica holds %s, %v, and the writer %s, %v", round, short(caughtUp), err, short(writers), writerErr)
		}
		opened.Close()
		again.Close()
		want, err := Verify(writerDirectory)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if got, err := Verify(replicaDirectory); err != nil || got.Sequence != want.Sequence || got.Keys != want.Keys {
			t.Fatalf("round %d: the replica verifies as %v, %v and the stopped writer as %v", round, got, err, want)
		}
		modelAt, model = 0, map[string]string{}
	}
	t.Logf("%d rounds ran with %d cuts inside a requested checkpoint, and each replica caught up to a writer that verified alike.", rounds, checkpointing)
}

// TestReplicaKillOnDisk kills the writer and leaves the power on, so the page cache stays intact.
func TestReplicaKillOnDisk(t *testing.T) {
	nothing := func() error { return nil }
	replicaPowerRounds(t, t.TempDir(), 6, false, nothing, nothing)
}

// TestSynchronousKillOnDisk kills the synchronous writer and leaves the power on.
func TestSynchronousKillOnDisk(t *testing.T) {
	nothing := func() error { return nil }
	replicaPowerRounds(t, t.TempDir(), 6, true, nothing, nothing)
}
