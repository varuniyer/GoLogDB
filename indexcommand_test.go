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
)

// TestTheBinaryTakesTheIndexFlags runs the server with low after bytes and a rewrite ratio of 0 until it writes an index file,
// and stops it with SIGTERM, which writes a final one. A second server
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
	}
	for _, flags := range [][]string{{"-index-file-after-bytes", "0"}, {"-index-file-rewrite-ratio", "-1"}} {
		refused, err := exec.Command(built, append([]string{"-data-directory", directory, "-admin-password-hash", hashFile}, flags...)...).CombinedOutput()
		if err == nil || !strings.Contains(string(refused), "the index file takes") {
			t.Errorf("the server with %v ended with %v and printed %q", flags, err, refused)
		}
	}
}
