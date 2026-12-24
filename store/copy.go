package store

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// readTreeImage reads into buffer, from offset, the pages of the tree's file that the root covers, with the root
// alone in its slot. A page that the checkpoint leaves unused reads as whatever it holds.
func readTreeImage(tree file, root rootRecord, buffer []byte, offset int64) error {
	clear(buffer)
	if _, err := tree.ReadAt(buffer, offset); err != nil && err != io.EOF {
		return err
	}
	for slot := range uint32(2) {
		page := make([]byte, pageBytes)
		if number, held := rootPage(root); number == slot {
			page = held
		}
		if at := int64(slot)*int64(pageBytes) - offset; at < int64(len(buffer)) && at+int64(len(page)) > 0 {
			copy(buffer[max(at, 0):], page[max(-at, 0):])
		}
	}
	return nil
}

// treeBytes returns the size of the pages that a root covers.
func treeBytes(root rootRecord) int64 { return int64(root.Pages) * int64(pageBytes) }

// The image of a checkpoint is what a replica copies: the pages of the tree's file that the root covers, and
// then the value files that the root names, in its order.
func imageBytes(root rootRecord, valueFiles []valueFile) (size int64) {
	size = treeBytes(root)
	for _, held := range valueFiles {
		size += int64(held.size)
	}
	return size
}

// A Retention keeps what one replica's connection needs: the segments from the one that it reads, and the
// checkpoint that it copies with its value files. Its methods run on one goroutine.
type Retention struct {
	store      *Store
	segment    *uint32
	root       *rootRecord
	valueFiles []valueFile
}

func (store *Store) Retain() *Retention {
	retention := &Retention{store: store}
	store.holding.Lock()
	defer store.holding.Unlock()
	store.retentions[retention] = true
	return retention
}

// KeepSegments marks segment as the lowest that the replica has still to read, so its copy of a checkpoint is over.
func (retention *Retention) KeepSegments(segment uint32) {
	retention.store.holding.Lock()
	defer retention.store.holding.Unlock()
	retention.segment, retention.root = &segment, nil
}

func (retention *Retention) Release() {
	retention.store.holding.Lock()
	defer retention.store.holding.Unlock()
	delete(retention.store.retentions, retention)
}

// ReadCheckpoint returns up to most bytes of a checkpoint's image from offset. A read at offset 0 pins the last
// checkpoint for the later reads.
func (retention *Retention) ReadCheckpoint(offset int64, most int) (LogRead, error) {
	store := retention.store
	// reading covers both the read of the root and its retention, so a checkpoint publishes before both or after both.
	store.reading.RLock()
	pages := store.pages
	taken := offset == 0 || retention.root == nil
	if taken {
		root := store.root
		store.holding.Lock()
		retention.root, retention.segment = &root, &root.Segment
		store.holding.Unlock()
	}
	store.reading.RUnlock()
	if taken {
		valueFiles, err := pages.valueFilesOf(*retention.root)
		if err != nil {
			retention.KeepSegments(*retention.segment)
			return LogRead{}, err
		}
		retention.valueFiles = valueFiles
	}
	read := LogRead{State: LogData, Segment: retention.root.Segment, Size: imageBytes(*retention.root, retention.valueFiles), Sequence: retention.root.Sequence}
	if offset < 0 || offset > read.Size {
		return read, fmt.Errorf("the checkpoint's image holds %d bytes, and a read names offset %d", read.Size, offset)
	}
	read.Data = make([]byte, min(int64(most), read.Size-offset))
	rest, start := read.Data, treeBytes(*retention.root)
	if offset < start {
		length := min(int64(len(rest)), start-offset)
		if err := readTreeImage(pages.file, *retention.root, rest[:length], offset); err != nil {
			return read, err
		}
		rest, offset = rest[length:], offset+length
	}
	for _, held := range retention.valueFiles {
		end := start + int64(held.size)
		if len(rest) > 0 && offset < end {
			opened, err := pages.openValueFile(held.number)
			if err != nil {
				return read, err
			}
			length := min(int64(len(rest)), end-offset)
			if _, err := opened.ReadAt(rest[:length], offset-start); err != nil && err != io.EOF {
				return read, err
			}
			rest, offset = rest[length:], offset+length
		}
		start = end
	}
	return read, nil
}

// A CheckpointCopy is a checkpoint that a replica receives in place of its tree and log, because the
// primary trimmed the log that the replica needs. One goroutine uses it, and Store calls may run beside it.
type CheckpointCopy struct {
	store *Store
	file  file
	size  int64
}

func (store *Store) temporaryTree() string { return filepath.Join(store.directory, temporaryTreeName) }

func (store *Store) BeginCheckpointCopy() (*CheckpointCopy, error) {
	opened, err := store.files.OpenFile(store.temporaryTree(), os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return &CheckpointCopy{store: store, file: opened}, nil
}

// Size returns the bytes received, which is the offset that the next ReadCheckpoint names.
func (checkpointCopy *CheckpointCopy) Size() int64 { return checkpointCopy.size }

func (checkpointCopy *CheckpointCopy) Append(chunk []byte) error {
	_, err := checkpointCopy.file.Write(chunk)
	checkpointCopy.size += int64(len(chunk))
	return err
}

func (checkpointCopy *CheckpointCopy) Abort() {
	checkpointCopy.file.Close()
	checkpointCopy.store.files.Remove(checkpointCopy.store.temporaryTree())
}

// Finish makes the copy the store's tree and value files and opens the store on them. A failure before the tree takes its
// name leaves the store as it was, and one after it stops the store.
func (checkpointCopy *CheckpointCopy) Finish() error {
	store := checkpointCopy.store
	defer checkpointCopy.Abort()
	pages := newPager(store.files, store.directory, checkpointCopy.file, 0)
	root, found, err := readRoot(pages)
	if err != nil {
		return err
	}
	var valueFiles []valueFile
	if found && treeBytes(root) <= checkpointCopy.size {
		if valueFiles, err = pages.valueFilesOf(root); err != nil {
			return err
		}
	}
	if !found || imageBytes(root, valueFiles) != checkpointCopy.size {
		return errors.New("the copy of the checkpoint is incomplete")
	}
	store.viewing.Lock()
	defer store.viewing.Unlock()
	store.checkpointing.Lock()
	defer store.checkpointing.Unlock()
	store.writing.Lock()
	defer store.writing.Unlock()
	if store.failed != nil {
		return store.failed
	}
	if root.Sequence < store.sequence || root.Segment <= store.segment {
		return fmt.Errorf("the checkpoint is at sequence %d and segment %d, behind the store's sequence %d and segment %d", root.Sequence, root.Segment, store.sequence, store.segment)
	}
	// The value files move out of the image, which leaves the tree's pages. A file that the store has at its full
	// size has the same bytes, because each file has its own number.
	start := treeBytes(root)
	for _, held := range valueFiles {
		opened, err := store.files.OpenFile(valuePath(store.directory, held.number), os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		size, err := opened.Seek(0, io.SeekEnd)
		if err == nil && size != int64(held.size) {
			if err = opened.Truncate(0); err == nil {
				_, err = opened.Seek(0, io.SeekStart)
			}
			if err == nil {
				_, err = io.Copy(opened, io.NewSectionReader(checkpointCopy.file, start, int64(held.size)))
			}
		}
		if err == nil {
			err = opened.Sync()
		}
		if err = errors.Join(err, opened.Close()); err != nil {
			return err
		}
		start += int64(held.size)
	}
	if err := checkpointCopy.file.Truncate(treeBytes(root)); err != nil {
		return err
	}
	if err := checkpointCopy.file.Sync(); err != nil {
		return err
	}
	if err := store.files.SyncDirectory(store.directory); err != nil {
		return err
	}
	store.reading.Lock()
	defer store.reading.Unlock()
	if err := store.files.Rename(store.temporaryTree(), filepath.Join(store.directory, treeName)); err != nil {
		return err
	}
	err = store.files.SyncDirectory(store.directory)
	if err == nil {
		previousPages, previousLog := store.pages, store.log
		err = store.load()
		if store.pages != previousPages {
			err = errors.Join(err, previousLog.Close(), previousPages.close())
		}
	}
	if err != nil {
		store.failed = err
		return err
	}
	store.notify()
	return nil
}
