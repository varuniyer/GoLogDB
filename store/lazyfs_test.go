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
	directory, pipe := os.Getenv("GOLOGDB_LAZYFS_DIRECTORY"), os.Getenv("GOLOGDB_LAZYFS_FIFO")
	if directory == "" || pipe == "" {
		t.Skip("this test needs GOLOGDB_LAZYFS_DIRECTORY inside a LazyFS mount and GOLOGDB_LAZYFS_FIFO, that mount's command pipe")
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	clearCache := func() error {
		if err := os.WriteFile(pipe, []byte("lazyfs::clearCache-cache\n"), 0); err != nil {
			return err
		}
		time.Sleep(500 * time.Millisecond)
		return nil
	}
	// The mount must lose a write without a sync and keep one with a sync, or the rounds show nothing.
	probe := filepath.Join(directory, "probe")
	opened, err := os.Create(probe)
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
	if kept, _ := os.ReadFile(probe); string(kept) != "synced" {
		t.Fatalf("after LazyFS cleared its cache the probe file holds %q", kept)
	}
	os.Remove(probe)
	powerRounds(t, directory, *powerRoundCount, clearCache, func() error { return nil })
}
