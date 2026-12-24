package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestPowerCutLazyFS writes through a LazyFS mount and has LazyFS drop the data that only its cache
// holds. It runs only when GOLOGDB_LAZYFS_DIRECTORY names a directory inside a LazyFS mount and
// GOLOGDB_LAZYFS_FIFO names that mount's command pipe.
func TestPowerCutLazyFS(t *testing.T) {
	lazyFS(t, func(directory string, cut, restore func() error) {
		powerRounds(t, directory, *powerRoundCount, cut, restore)
	})
}

// TestReplicaPowerCutLazyFS runs a replica on that mount, and a writer on a disk that LazyFS spares.
func TestReplicaPowerCutLazyFS(t *testing.T) {
	lazyFS(t, func(directory string, cut, restore func() error) {
		replicaPowerRounds(t, directory, *powerRoundCount, false, cut, restore)
	})
}

// TestSynchronousPowerCutLazyFS runs the replica on that mount and a synchronous writer on a disk that LazyFS spares.
func TestSynchronousPowerCutLazyFS(t *testing.T) {
	lazyFS(t, func(directory string, cut, restore func() error) {
		replicaPowerRounds(t, directory, *powerRoundCount, true, cut, restore)
	})
}

// lazyFS checks the mount and runs rounds on a directory of it.
func lazyFS(t *testing.T, rounds func(directory string, cut, restore func() error)) {
	directory, pipe := os.Getenv("GOLOGDB_LAZYFS_DIRECTORY"), os.Getenv("GOLOGDB_LAZYFS_FIFO")
	if directory == "" || pipe == "" {
		t.Skip("this test needs GOLOGDB_LAZYFS_DIRECTORY inside a LazyFS mount and GOLOGDB_LAZYFS_FIFO, that mount's command pipe")
	}
	// A control leaves its store damaged on the mount that the runs share, so each starts from an empty directory.
	for _, left := range []string{directory, backupsOf(directory)} {
		if err := os.RemoveAll(left); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	clearCache := func() error {
		if err := os.WriteFile(pipe, []byte("lazyfs::clear-cache\n"), 0); err != nil {
			return err
		}
		time.Sleep(500 * time.Millisecond)
		return nil
	}
	// The mount must lose a write without a sync and keep one with a sync, or the rounds show nothing.
	mountCheckFile := filepath.Join(directory, "mount-check")
	opened, err := os.Create(mountCheckFile)
	if err != nil {
		t.Fatal(err)
	}
	opened.WriteString("synced")
	if err := opened.Sync(); err != nil {
		t.Fatal(err)
	}
	opened.WriteString(" and not synced")
	opened.Close()
	if err := clearCache(); err != nil {
		t.Fatal(err)
	}
	if kept, _ := os.ReadFile(mountCheckFile); string(kept) != "synced" {
		t.Fatalf("after LazyFS cleared its cache the mount check file holds %q", kept)
	}
	os.Remove(mountCheckFile)
	rounds(directory, clearCache, func() error { return nil })
}
