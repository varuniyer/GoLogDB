// Package store keeps keys and values in a B+tree on disk behind a write-ahead log. A commit is one
// checksummed record of the log that is written and synced before it is acknowledged, and its changes
// stay in memory until a checkpoint writes them into the tree and trims the log.
package store

import (
	"io"
	"os"
	"syscall"
)

// A file is the part of *os.File that the store uses, so a test can stand in for it.
type file interface {
	io.Reader
	io.ReaderAt
	io.Writer
	io.WriterAt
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
	// Share takes a shared lock on a tree's file until it closes, and Shared reports whether another open of it holds one.
	Share(opened file) error
	Shared(opened file) bool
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

func (disk) Share(opened file) error {
	return syscall.Flock(int(opened.(*os.File).Fd()), syscall.LOCK_SH)
}

func (disk) Shared(opened file) bool {
	descriptor := int(opened.(*os.File).Fd())
	if syscall.Flock(descriptor, syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return true
	}
	syscall.Flock(descriptor, syscall.LOCK_UN)
	return false
}

// rewoundSize returns a file's size and leaves its offset at the start.
func rewoundSize(opened file) (int64, error) {
	size, err := opened.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = opened.Seek(0, io.SeekStart)
	}
	return size, err
}
