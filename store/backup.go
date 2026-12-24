package store

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Backup copies the store in the directory data into the empty directory to, as docs/backup.md states.
func Backup(data, to string) (Summary, error) { return backupOn(disk{}, disk{}, data, to) }

func backupOn(source, destination fileSystem, data, to string) (Summary, error) {
	existing, err := destination.ReadDirectory(to)
	if err != nil {
		return Summary{}, err
	}
	if len(existing) > 0 {
		return Summary{}, fmt.Errorf("%s is not empty", to)
	}
	// A bad record that bytes follow is damage, and a second read tells it from a read that raced a writer.
	for attempt := 0; ; attempt++ {
		summary, err := backupOnce(source, destination, data, to)
		if attempt == 1 || !errors.As(err, new(*damageError)) {
			return summary, err
		}
	}
}

func openSharedCheckpoint(files fileSystem, directory, name string) (*pager, rootRecord, error) {
	tree, err := files.OpenFile(filepath.Join(directory, name), os.O_RDONLY, 0)
	if err != nil {
		return nil, rootRecord{}, err
	}
	pages := newPager(files, directory, tree, 0)
	if err := files.Share(tree); err != nil {
		pages.close()
		return nil, rootRecord{}, err
	}
	root, found, err := readRoot(pages)
	if err != nil || !found {
		pages.close()
		return nil, rootRecord{}, errors.Join(err, fmt.Errorf("%s holds no checkpoint", directory))
	}
	return pages, root, nil
}

// backupOnce is one attempt of a backup, a function of its own so that its deferred cleanup runs when the
// attempt ends.
func backupOnce(source, destination fileSystem, data, to string) (summary Summary, err error) {
	pages, root, err := openSharedCheckpoint(source, data, treeName)
	if err != nil {
		return summary, err
	}
	defer pages.close()
	valueFiles, err := pages.valueFilesOf(root)
	if err != nil {
		return summary, err
	}
	// The files open at once, so they stay readable where a replica's copy of a checkpoint removes their names.
	opened := make([]file, len(valueFiles))
	for i, held := range valueFiles {
		if opened[i], err = source.OpenFile(valuePath(data, held.number), os.O_RDONLY, 0); err != nil {
			return summary, err
		}
		defer opened[i].Close()
	}
	segments, err := logSegments(source, data)
	if err != nil {
		return summary, err
	}
	following, err := followingSegments(segments, root)
	if err != nil {
		return summary, err
	}
	var written []string
	defer func() {
		if err != nil {
			for _, name := range written {
				destination.Remove(name)
			}
		}
	}()
	create := func(name string, fill func(io.Writer) error) error {
		created, err := destination.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		written = append(written, name)
		buffered := bufio.NewWriterSize(created, 1<<20)
		if err = fill(buffered); err == nil {
			err = buffered.Flush()
		}
		if err == nil {
			err = created.Sync()
		}
		return errors.Join(err, created.Close())
	}
	temporary, final := filepath.Join(to, temporaryTreeName), filepath.Join(to, treeName)
	err = create(temporary, func(out io.Writer) error {
		chunk := make([]byte, 64*pageBytes)
		for offset, size := int64(0), treeBytes(root); offset < size; offset += int64(len(chunk)) {
			chunk = chunk[:min(int64(len(chunk)), size-offset)]
			if err := readTreeImage(pages.file, root, chunk, offset); err != nil {
				return err
			}
			if _, err := out.Write(chunk); err != nil {
				return err
			}
		}
		return nil
	})
	for i, held := range valueFiles {
		if err != nil {
			break
		}
		err = create(valuePath(to, held.number), func(out io.Writer) error {
			_, err := io.CopyN(out, opened[i], int64(held.size))
			return err
		})
	}
	checksum := root.Checksum
	for i, segment := range following {
		if err != nil {
			break
		}
		err = create(segmentPath(to, segment), func(out io.Writer) error {
			logFile, err := source.OpenFile(segmentPath(data, segment), os.O_RDONLY, 0)
			if err != nil {
				return err
			}
			defer logFile.Close()
			size, err := rewoundSize(logFile)
			if err != nil {
				return err
			}
			// The records after the last marker are a commit that awaits its marker.
			var unmarked []logRecord
			good, err := readRecords(logFile, segment, checksum, size, func(record logRecord) error {
				if unmarked = append(unmarked, record); !record.isMarker {
					return nil
				}
				for _, whole := range unmarked {
					if _, err := out.Write(whole.header[:]); err != nil {
						return err
					}
					if _, err := out.Write(whole.payload); err != nil {
						return err
					}
				}
				checksum, unmarked = record.chainedChecksum, unmarked[:0]
				return nil
			})
			// A segment ends at a marker before the next one starts, so an earlier one that ends elsewhere is damaged.
			if err == nil && i < len(following)-1 && (good != size || len(unmarked) > 0) {
				err = &damageError{segment, good, size}
			}
			return err
		})
	}
	if err == nil {
		summary, err = verifyOn(destination, to, temporaryTreeName)
	}
	// The segments' names are durable before the tree's name makes the backup one that opens.
	if err == nil {
		err = destination.SyncDirectory(to)
	}
	if err == nil {
		written = append(written, final)
		err = destination.Rename(temporary, final)
	}
	if err == nil {
		err = destination.SyncDirectory(to)
	}
	return summary, err
}
