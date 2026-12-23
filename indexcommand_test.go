package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"GoLogDB/store"
)

// TestTheBinaryTakesTheIndexFlags runs the server with low after bytes and a rewrite ratio of 0 until it writes an index file,
// stops it with SIGTERM, which writes a final one, and checks the directory with gologdb verify -index. A second server
// that takes -no-index-file leaves no index file, and the server refuses 0 after bytes and a negative ratio.
func TestTheBinaryTakesTheIndexFlags(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	hash, err := hashPassword(adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	hashFile := filepath.Join(directory, "hash")
	if err := os.WriteFile(hashFile, []byte(hash), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, ignoring := range []bool{false, true} {
		data := filepath.Join(directory, fmt.Sprint("data", ignoring))
		flags := []string{"-data-directory", data, "-admin-password-hash", hashFile, "-index-file-after-bytes", "500", "-index-file-rewrite-ratio", "0"}
		if ignoring {
			flags = append(flags, "-no-index-file")
		}
		process, address := runBinary(t, built, flags...)
		login(t, address, nil, adminName, adminPassword).must(t, statusOK, setCredentialRequest("one", "one password"))
		client := login(t, address, nil, "one", "one password")
		for i := range 40 {
			client.must(t, statusOK, putRequest(fmt.Sprint("key", i), strings.Repeat("v", 50)))
		}
		indexFile := filepath.Join(data, "00000000.index-log")
		if !ignoring {
			deadline := time.Now().Add(10 * time.Second)
			for _, err := os.Stat(indexFile); err != nil && time.Now().Before(deadline); _, err = os.Stat(indexFile) {
				time.Sleep(10 * time.Millisecond)
			}
		}
		if err := process.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := process.Wait(); err != nil {
			t.Fatalf("the server ended with %v after SIGTERM", err)
		}
		_, fileStatusErr := os.Stat(indexFile)
		if (fileStatusErr == nil) == ignoring {
			t.Errorf("with -no-index-file %v the index file's stat gave %v", ignoring, fileStatusErr)
		}
		if !ignoring {
			printed, logged, status := run(t, built, "verify", "-index", data)
			if status != 0 || logged != "" || strings.Count(printed, "\n") != 2 || !strings.Contains(printed, "equals a replay of the data log") {
				t.Errorf("verify -index exited with %d, printed %q, and logged %q", status, printed, logged)
			}
		}
	}
	for _, flags := range [][]string{{"-index-file-after-bytes", "0"}, {"-index-file-rewrite-ratio", "-1"}} {
		refused, err := exec.Command(built, append([]string{"-data-directory", directory, "-admin-password-hash", hashFile}, flags...)...).CombinedOutput()
		if err == nil || !strings.Contains(string(refused), "the index file takes") {
			t.Errorf("the server with %v ended with %v and printed %q", flags, err, refused)
		}
	}
}

// TestRebuildIndexAndVerifyIndexCommands writes an index file with gologdb rebuild-index, verifies it, and requires
// verify -index to fail on a partially written index file and on a missing one, and rebuild-index to fail while a store holds the directory.
func TestRebuildIndexAndVerifyIndexCommands(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	opened, err := store.OpenWithoutIndexFile(directory)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 30 {
		if err := opened.Update(func(transaction *store.Transaction) error {
			transaction.Put([]byte(fmt.Sprint("k", i)), []byte("value"))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	indexFile := filepath.Join(directory, "00000000.index-log")
	if _, logged, status := run(t, built, "rebuild-index", directory); status != 1 || logged == "" {
		t.Errorf("rebuild-index of a directory that a store holds exited with %d and logged %q", status, logged)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(indexFile); err == nil {
		t.Fatal("a store that ignores the index wrote an index file")
	}
	if _, logged, status := run(t, built, "verify", "-index", directory); status != 1 || !strings.Contains(logged, "no index file that matches") {
		t.Errorf("verify -index without an index file exited with %d and logged %q", status, logged)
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
	whole, err := os.ReadFile(indexFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(indexFile, whole[:len(whole)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, logged, status := run(t, built, "verify", "-index", directory); status != 1 || logged == "" {
		t.Errorf("verify -index of a partially written index file exited with %d and logged %q", status, logged)
	}
	for _, arguments := range [][]string{{"rebuild-index"}, {"rebuild-index", directory, directory}, {"verify", "-index"}} {
		if printed, _, status := run(t, built, arguments...); status != 2 || printed != "" {
			t.Errorf("%v exited with %d and printed %q", arguments, status, printed)
		}
	}
}
