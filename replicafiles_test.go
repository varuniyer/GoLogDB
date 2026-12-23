package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gologdb/store"
)

func TestTheIdentityIsMadeOnceAndRead(t *testing.T) {
	directory := t.TempDir()
	first, err := loadIdentity(directory)
	if err != nil || len(first) != identityBytes || bytes.Equal(first, make([]byte, identityBytes)) {
		t.Fatalf("the first load returned %x, %v", first, err)
	}
	again, err := loadIdentity(directory)
	if err != nil || !bytes.Equal(again, first) {
		t.Fatalf("the second load returned %x, %v, and the first %x", again, err, first)
	}
	other, err := loadIdentity(t.TempDir())
	if err != nil || bytes.Equal(other, first) {
		t.Fatalf("two directories got the identities %x and %x, %v", first, other, err)
	}
	if entries, _ := os.ReadDir(directory); len(entries) != 1 || entries[0].Name() != identityFile {
		t.Fatalf("the directory holds %v after the loads", entries)
	}
}

func TestAMalformedIdentityStopsTheFollower(t *testing.T) {
	for name, content := range map[string]string{
		"an empty file":      "",
		"short digits":       "00112233\n",
		"no line end":        strings.Repeat("a", 32),
		"digits outside hex": strings.Repeat("g", 32) + "\n",
		"a second line":      strings.Repeat("a", 32) + "\nb\n",
	} {
		directory := t.TempDir()
		if err := os.WriteFile(filepath.Join(directory, identityFile), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		identity, err := loadIdentity(directory)
		if err == nil {
			t.Errorf("%s: the load returned %x", name, identity)
		}
	}
}

func TestTheStateRoundTripsAndRejectsOtherContent(t *testing.T) {
	directory := t.TempDir()
	if _, found, err := readSynchronousState(directory); found || err != nil {
		t.Fatalf("a directory without the file reads as found %v, %v", found, err)
	}
	for _, state := range []synchronousState{{}, {state: 2, required: 1, counted: 3, sequence: 1 << 60}, {state: 1, required: 1<<32 - 1, counted: 1<<32 - 1, sequence: 1<<64 - 1}} {
		if err := writeSynchronousState(directory, state); err != nil {
			t.Fatal(err)
		}
		if got, found, err := readSynchronousState(directory); err != nil || !found || got != state {
			t.Fatalf("the state %v reads back as %v, %v, %v", state, got, found, err)
		}
	}
	for name, content := range map[string]string{
		"a state of 3":         "3 1 1 5\n",
		"three numbers":        "2 1 1\n",
		"five numbers":         "2 1 1 5 6\n",
		"a negative number":    "2 -1 1 5\n",
		"a count over 32 bits": "2 4294967296 1 5\n",
		"a second line":        "2 1 1 5\n2 1 1 5\n",
		"no line end":          "2 1 1 5",
		"text":                 "up to date\n",
	} {
		if err := os.WriteFile(filepath.Join(directory, synchronousStateFile), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, found, err := readSynchronousState(directory); err == nil || found {
			t.Errorf("%s reads as %v, %v", name, got, found)
		}
	}
}

// TestTheStoreOpensADirectoryWithTheFollowerFiles requires that the store ignores both files and a leftover
// temporary file of either.
func TestTheStoreOpensADirectoryWithTheFollowerFiles(t *testing.T) {
	directory := t.TempDir()
	if _, err := loadIdentity(directory); err != nil {
		t.Fatal(err)
	}
	if err := writeSynchronousState(directory, synchronousState{state: 2, required: 1, counted: 1, sequence: 4}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{identityFile + ".tmp", synchronousStateFile + ".tmp"} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte("half"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	opened, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	opened.Close()
	if _, found, err := readSynchronousState(directory); err != nil || !found {
		t.Fatalf("the state after the open reads as %v, %v", found, err)
	}
	if _, err := loadIdentity(directory); err != nil {
		t.Fatal(err)
	}
}
