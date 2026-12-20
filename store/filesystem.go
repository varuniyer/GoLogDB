// Package store keeps keys and values in an append-only log, which is one numbered file, a segment.
// A commit is one checksummed record that is written and synced before it is acknowledged. An index in
// memory maps each key to its value's place, and a compaction writes the live records to a new segment.
package store

import (
	"io"
	"os"
)

// A file is the part of *os.File that the store uses, so a test can stand in for it.
type file interface {
	io.Reader
	io.ReaderAt
	io.Writer
	io.Seeker
	io.Closer
	Sync() error
	Truncate(size int64) error
}

// A fileSystem is every call that reaches the directory, so a test can stand in for the disk.
type fileSystem interface {
	OpenFile(name string, flag int, mode os.FileMode) (file, error)
	Rename(from, to string) error
	Remove(name string) error
	ReadDirectory(directory string) ([]string, error)
	SyncDirectory(directory string) error
}

type disk struct{}

func (disk) OpenFile(name string, flag int, mode os.FileMode) (file, error) {
	return os.OpenFile(name, flag, mode)
}

func (disk) Rename(from, to string) error { return os.Rename(from, to) }

func (disk) Remove(name string) error { return os.Remove(name) }

func (disk) ReadDirectory(directory string) ([]string, error) {
	entries, err := os.ReadDir(directory)
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names, err
}

func (disk) SyncDirectory(directory string) error {
	opened, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer opened.Close()
	return opened.Sync()
}
