package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gologdb/store"
)

// TestRebuildIndexAndVerifyIndexCommands writes a snapshot with gologdb rebuild-index, verifies it, and requires
// verify -index to fail on a torn snapshot and on a missing one, and rebuild-index to fail while a store holds the directory.
func TestRebuildIndexAndVerifyIndexCommands(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	opened, err := store.OpenWithoutIndexSnapshot(directory)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 30 {
		if err := opened.Update(func(tx *store.Transaction) error {
			tx.Put([]byte(fmt.Sprint("k", i)), []byte("value"))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := filepath.Join(directory, "00000000.index-log")
	if _, logged, status := run(t, built, "rebuild-index", directory); status != 1 || logged == "" {
		t.Errorf("rebuild-index of a directory that a store holds exited with %d and logged %q", status, logged)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(snapshot); err == nil {
		t.Fatal("a store that ignores the index wrote a snapshot")
	}
	if _, logged, status := run(t, built, "verify", "-index", directory); status != 1 || !strings.Contains(logged, "no index snapshot that matches") {
		t.Errorf("verify -index without a snapshot exited with %d and logged %q", status, logged)
	}
	if printed, logged, status := run(t, built, "verify", directory); status != 0 || logged != "" || strings.Count(printed, "\n") != 1 {
		t.Errorf("verify without -index exited with %d, printed %q, and logged %q", status, printed, logged)
	}
	if printed, logged, status := run(t, built, "rebuild-index", directory); status != 0 || printed != "" || logged != "" {
		t.Fatalf("rebuild-index exited with %d, printed %q, and logged %q", status, printed, logged)
	}
	if printed, _, status := run(t, built, "verify", "-index", directory); status != 0 || !strings.Contains(printed, "30 keys") {
		t.Errorf("verify -index after rebuild-index exited with %d and printed %q", status, printed)
	}
	whole, err := os.ReadFile(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapshot, whole[:len(whole)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, logged, status := run(t, built, "verify", "-index", directory); status != 1 || logged == "" {
		t.Errorf("verify -index of a torn snapshot exited with %d and logged %q", status, logged)
	}
	for _, arguments := range [][]string{{"rebuild-index"}, {"rebuild-index", directory, directory}, {"verify", "-index"}} {
		if printed, _, status := run(t, built, arguments...); status != 2 || printed != "" {
			t.Errorf("%v exited with %d and printed %q", arguments, status, printed)
		}
	}
}
