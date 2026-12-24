package store

import (
	"bytes"
	"fmt"
	"testing"
)

// compressedPrimary returns a store that holds 200 compressible values of 2000 bytes, and the files of its disk.
func compressedPrimary(t *testing.T) (*Store, *memoryFileSystem) {
	store, memory := compressedStore(t, 256, 5)
	for i := range 200 {
		put(t, store, fmt.Sprintf("key%03d", i), compressible(2000+i))
	}
	return store, memory
}

// TestReplicaAndBackupCopyStoredBytes checks that a replica and a backup hold the primary's log byte for byte, which
// is smaller than the values they carry, and that each reads the same values.
func TestReplicaAndBackupCopyStoredBytes(t *testing.T) {
	primary, memory := compressedPrimary(t)
	log := memory.volatile()["00000000.log"]
	if raw := 200 * 2000; len(log) > raw/5 {
		t.Fatalf("the primary's log holds %d bytes for %d bytes of compressible values", len(log), raw)
	}
	replicaMemory := newMemoryFileSystem(nil)
	replica, err := openOn(replicaMemory, "f")
	if err != nil {
		t.Fatal(err)
	}
	if err := pull(primary, replica, 4096); err != nil {
		t.Fatal(err)
	}
	if got := replicaMemory.volatile()["00000000.log"]; !bytes.Equal(got, log) {
		t.Errorf("the replica's log holds %d bytes and the primary's %d", len(got), len(log))
	}
	backups := newMemoryFileSystem(nil)
	summary, err := backupOn(memory, backups, "d", "b")
	if err != nil {
		t.Fatal(err)
	}
	if got := backups.volatile()["00000000.log"]; !bytes.Equal(got, log) || summary.Size != int64(len(backups.volatile()[treeName])+len(log)) {
		t.Errorf("the backup holds %d bytes of log in a summary of %d bytes, and the primary's log %d", len(got), summary.Size, len(log))
	}
	restored, err := openOn(newMemoryFileSystem(backups.volatile()), "b")
	if err != nil {
		t.Fatal(err)
	}
	for _, store := range []*Store{replica, restored} {
		found, err := contents(store)
		if err != nil || len(found) != 200 || found["key007"] != string(compressible(2007)) {
			t.Errorf("a copy holds %d keys, %v", len(found), err)
		}
	}
}

func TestCheckpointKeepsValuesCompressed(t *testing.T) {
	store, memory := compressedPrimary(t)
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if size := checkpointedBytes(memory.volatile()); size > 200*2000/5 || !compressedOf(store, "key100") {
		t.Errorf("the tree and the value files hold %d bytes, and key100 is compressed: %v", size, compressedOf(store, "key100"))
	}
	requireGet(t, store, "key100", string(compressible(2100)), 101)
}

// TestVerifyAndCopiesCheckStoredBytesWithoutInflating gives each reader a compressed put whose stored bytes fail to
// inflate and whose checksum holds. Verify, a replica, a backup, and a checkpoint accept it, and a get returns the
// damaged-value error.
func TestVerifyAndCopiesCheckStoredBytesWithoutInflating(t *testing.T) {
	log := logWithStoredValue([]byte{0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff})
	if _, err := verifyBytes(log); err != nil {
		t.Errorf("verify returned %v", err)
	}
	memory := newMemoryFileSystem(withLog(log))
	backups := newMemoryFileSystem(nil)
	if _, err := backupOn(memory, backups, "d", "b"); err != nil {
		t.Errorf("backup returned %v", err)
	}
	store, err := openOn(newMemoryFileSystem(memory.volatile()), "d")
	if err != nil {
		t.Fatal(err)
	}
	replica, err := openOn(newMemoryFileSystem(nil), "f")
	if err != nil {
		t.Fatal(err)
	}
	if err := pull(store, replica, 4096); err != nil {
		t.Errorf("a pull returned %v", err)
	}
	if err := store.Checkpoint(); err != nil {
		t.Errorf("a checkpoint returned %v", err)
	}
	if _, _, _, err := getFrom(store, "a"); err == nil {
		t.Error("a get returned no error")
	}
}

// TestVerifyRefusesAFlippedBitInStoredBytes flips each bit of one compressed value's stored bytes and its checksum.
func TestVerifyRefusesAFlippedBitInStoredBytes(t *testing.T) {
	log := logWithStoredValue(storedFrom(compressible(300)))
	for offset := headerBytes + 8 + 1 + 4 + 1 + 8 + 4; offset < len(log)-headerBytes; offset++ {
		for bit := range 8 {
			damaged := bytes.Clone(log)
			damaged[offset] ^= 1 << bit
			if _, err := verifyBytes(damaged); err == nil {
				t.Fatalf("verify accepted a log with bit %d of byte %d flipped", bit, offset)
			}
		}
	}
}
