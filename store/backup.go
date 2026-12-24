package store

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
)

// Backup copies the newest segment of the directory data into the empty directory to. The directory data
// can be open in another process, and a failed backup removes the segment's name from to.
func Backup(data, to string) (SegmentSummary, error) { return backupOn(disk{}, disk{}, data, to) }

func backupOn(source, destination fileSystem, data, to string) (SegmentSummary, error) {
	existing, err := destination.ReadDirectory(to)
	if err != nil {
		return SegmentSummary{}, err
	}
	if len(existing) > 0 {
		return SegmentSummary{}, fmt.Errorf("%s is not empty", to)
	}
	// A bad record that bytes follow is damage, and a second read tells it from a read that raced a writer.
	for attempt := 0; ; attempt++ {
		summary, err := backupSegment(source, destination, data, to)
		if attempt == 1 || !errors.As(err, new(*damageError)) {
			return summary, err
		}
	}
}

// backupSegment is one attempt of a backup, a function of its own because its deferred cleanup runs when the
// attempt ends. It reads at most the size that the segment has when the read starts.
func backupSegment(source, destination fileSystem, data, to string) (summary SegmentSummary, err error) {
	var segment uint32
	var segmentFile file
	// An open that removes an older segment between the listing and the open sends the backup back to the listing.
	for attempt := 0; segmentFile == nil; attempt++ {
		entries, err := source.ReadDirectory(data)
		if err != nil {
			return summary, err
		}
		segments, err := logSegments(entries)
		if err != nil {
			return summary, err
		}
		if len(segments) == 0 {
			return summary, fmt.Errorf("%s holds no segment", data)
		}
		segment = slices.Max(segments)
		opened, err := source.OpenFile(segmentPath(data, segment), os.O_RDONLY, 0)
		if err == nil {
			segmentFile = opened
		} else if attempt == 2 || !errors.Is(err, os.ErrNotExist) {
			return summary, err
		}
	}
	defer segmentFile.Close()
	size, err := segmentFile.Seek(0, io.SeekEnd)
	if err == nil {
		_, err = segmentFile.Seek(0, io.SeekStart)
	}
	if err != nil {
		return summary, err
	}
	temporary, final := segmentPath(to, segment)+".tmp", segmentPath(to, segment)
	backupFile, err := destination.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return summary, err
	}
	renaming := false
	defer func() {
		if err != nil {
			backupFile.Close()
			destination.Remove(temporary)
			if renaming {
				destination.Remove(final)
			}
		}
	}()
	buffered := bufio.NewWriterSize(backupFile, 1<<20)
	var end int64
	var commit, sequence uint64
	_, err = readRecords(segmentFile, segment, segment, size, func(record logRecord) error {
		if record.isMarker {
			end, sequence = record.end, commit
		} else {
			commit = record.sequence
		}
		if _, err := buffered.Write(record.header[:]); err != nil {
			return err
		}
		_, err := buffered.Write(record.payload)
		return err
	})
	if err == nil {
		err = buffered.Flush()
	}
	// The bytes after the last marker are a commit that awaits its marker.
	if err == nil {
		err = backupFile.Truncate(end)
	}
	if err == nil {
		err = backupFile.Sync()
	}
	if err == nil {
		// The read goes through the page cache, so a failure here points to a bug in the backup.
		if summary, err = verifyFile(backupFile, segment); err == nil && (summary.Size != end || summary.Sequence != sequence) {
			err = fmt.Errorf("the backup of segment %d holds %d bytes through sequence %d and the read of the source ended at %d bytes and sequence %d", segment, summary.Size, summary.Sequence, end, sequence)
		}
	}
	if err == nil {
		err = backupFile.Close()
	}
	if err == nil {
		renaming = true
		err = destination.Rename(temporary, final)
	}
	if err == nil {
		err = destination.SyncDirectory(to)
	}
	return summary, err
}
