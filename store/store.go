package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// A Store holds one directory's log. writing serializes commits and compactions, and reading guards
// the index and the log's file. chainedChecksum is the checksum of the log's last record, sequence is the number
// of the last commit, and failed is the error after which the store refuses every commit.
type Store struct {
	writing               sync.Mutex
	reading               sync.RWMutex
	keys                  index
	deleted               *deletedKeys
	directory             string
	files                 fileSystem
	segment               uint32
	log                   file
	size                  int64
	chainedChecksum       uint32
	sequence              uint64
	failed                error
	changed               chan struct{}
	compression           *compression
	dictionaries          sync.Map
	useIndexFiles         bool
	indexFileAfterBytes   int64
	indexFileRewriteRatio float64
	hasIndexFile          bool
	covered, indexSize    int64
	indexFailed           bool
	indexFailedAt         int64
	firstSequence         uint64
	// lock is the directory's handle, on which Open holds an advisory lock until Close.
	lock *os.File
}

// Open opens the store whose log an existing directory holds, and starts an empty log in a directory
// without one. It reads the data log after the position that the index file covers, and it returns an error for
// a log that is damaged there, and for a directory that another open store holds, in this process or another.
func Open(directory string) (*Store, error) { return openDirectory(directory, true) }

// OpenWithoutIndexFile opens a store as Open does, except that it reads the whole data log and ignores every index file.
func OpenWithoutIndexFile(directory string) (*Store, error) {
	return openDirectory(directory, false)
}

func openDirectory(directory string, useIndexFiles bool) (*Store, error) {
	lock, err := os.Open(directory)
	if err != nil {
		return nil, err
	}
	// The kernel releases the lock when the handle closes, which a process's end does too.
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("another store holds %s: %w", directory, err)
	}
	store, err := openWith(disk{}, directory, useIndexFiles)
	if err != nil {
		lock.Close()
		return nil, err
	}
	store.lock = lock
	return store, nil
}

func openOn(files fileSystem, directory string) (*Store, error) {
	return openWith(files, directory, true)
}

func openWith(files fileSystem, directory string, useIndexFiles bool) (*Store, error) {
	store := &Store{directory: directory, files: files, keys: newIndex(), deleted: newDeletedKeys(), changed: make(chan struct{}),
		useIndexFiles: useIndexFiles, indexFileAfterBytes: DefaultIndexFileAfterBytes, indexFileRewriteRatio: DefaultIndexFileRewriteRatio}
	entries, err := files.ReadDirectory(directory)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry, ".tmp") {
			files.Remove(filepath.Join(directory, entry))
		}
	}
	segments, err := logSegments(entries)
	if err != nil {
		return nil, err
	}
	// A segment that a compaction wrote holds every live record, so the newest one stands alone. Its
	// name may not be on the disk yet, so the directory is synced before the others are deleted.
	if len(segments) > 1 {
		if err := files.SyncDirectory(directory); err != nil {
			return nil, err
		}
		store.segment = slices.Max(segments)
		for _, segment := range segments {
			if segment != store.segment {
				files.Remove(store.path(segment))
			}
		}
	} else if len(segments) == 1 {
		store.segment = segments[0]
	}
	// An index file of another segment is left over from a compaction that a crash cut short.
	for _, entry := range entries {
		if segment, isIndex := indexSegment(entry); isIndex && segment != store.segment {
			files.Remove(filepath.Join(directory, entry))
		}
	}
	if store.log, err = files.OpenFile(store.path(store.segment), os.O_CREATE|os.O_RDWR, 0o600); err != nil {
		return nil, err
	}
	size, err := store.log.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	from := int64(0)
	if useIndexFiles && store.loadIndex(size) {
		from = store.covered
	} else {
		store.chainedChecksum = store.segment
	}
	var marked bool
	if store.size, marked, err = store.replay(from, size); err != nil {
		return nil, err
	}
	// A commit that a crash cut short ends the log, and the next commit goes in its place.
	if err := store.log.Truncate(store.size); err != nil {
		return nil, err
	}
	if _, err := store.log.Seek(store.size, io.SeekStart); err != nil {
		return nil, err
	}
	if err := store.log.Sync(); err != nil {
		return nil, err
	}
	// A crash between a commit's sync and its marker leaves a whole record at the end, which is kept.
	// The marker follows a sync here too, because the record may be in the page cache alone.
	if !marked {
		if _, err := store.log.Write(encodeMarker(store.chainedChecksum)); err != nil {
			return nil, err
		}
		if err := store.log.Sync(); err != nil {
			return nil, err
		}
		store.size += headerBytes
	}
	return store, files.SyncDirectory(directory)
}

func (store *Store) path(segment uint32) string { return segmentPath(store.directory, segment) }

func segmentPath(directory string, segment uint32) string {
	return filepath.Join(directory, fmt.Sprintf("%08d.log", segment))
}

// logSegments returns the numbers that the names of a directory's segments state. A name that ends in
// .log and is not eight decimal digits is an error.
func logSegments(entries []string) ([]uint32, error) {
	var segments []uint32
	for _, entry := range entries {
		if number, isLog := strings.CutSuffix(entry, ".log"); isLog {
			segment, err := strconv.ParseUint(number, 10, 32)
			if err != nil || len(number) != 8 {
				return nil, fmt.Errorf("the directory holds %s, whose name states no segment number", entry)
			}
			segments = append(segments, uint32(segment))
		}
	}
	return segments, nil
}

// replay reads the log's records from offset from, where chainedChecksum is the checksum of the record before it, into the
// index. It returns the offset after the last whole record and whether a marker follows that record. A commit that a
// crash cut short ends the log. Any other bad record, and a failed read, is an error, because the records after it are lost.
func (store *Store) replay(from, size int64) (good int64, marked bool, err error) {
	if _, err = store.log.Seek(from, io.SeekStart); err != nil {
		return from, true, err
	}
	marked = true
	first := from == 0
	named := map[uint32]bool{}
	good, err = readRecords(store.log, store.segment, store.chainedChecksum, size-from, func(record logRecord) error {
		if record.isMarker {
			marked = true
			return nil
		}
		for _, currentChange := range record.changes {
			if currentChange.storedBytes != nil && binary.BigEndian.Uint32(currentChange.storedBytes) != 0 {
				named[binary.BigEndian.Uint32(currentChange.storedBytes)] = true
			}
		}
		applyChanges(&store.keys, record.changes, record.offsets, from+record.start)
		if first && store.segment > 0 {
			// A compacted segment holds no delete, so no change before its first record's sequence is known.
			store.deleted.minimum, store.firstSequence = record.sequence, record.sequence
		}
		first = false
		store.deleted.record(record.changes, record.sequence)
		marked, store.chainedChecksum, store.sequence = false, record.chainedChecksum, record.sequence
		return nil
	})
	var damage *damageError
	if errors.As(err, &damage) {
		damage.offset, damage.size = damage.offset+from, damage.size+from
	}
	for number := range named {
		if _, found := store.keys.find(dictionaryKey(number)); err == nil && !found {
			err = fmt.Errorf("segment %d is damaged: a value is compressed with the dictionary %d, which the log lacks", store.segment, number)
		}
	}
	return from + good, marked, err
}

// applyChanges puts the changes of a record that starts at base in the log into an index.
func applyChanges(keys *index, changes []change, offsets []int64, base int64) {
	for i, currentChange := range changes {
		if currentChange.isDelete {
			keys.remove(currentChange.key)
		} else {
			keys.set(currentChange.key, base+offsets[i], uint32(len(currentChange.logged())), currentChange.version, currentChange.storedBytes != nil)
		}
	}
}

// A closed store refuses every commit.
func (store *Store) Close() error {
	store.writing.Lock()
	defer store.writing.Unlock()
	store.reading.Lock()
	defer store.reading.Unlock()
	var indexErr error
	if store.failed == nil && store.useIndexFiles && (!store.hasIndexFile || store.covered < store.size) {
		indexErr = store.replaceIndexFile()
	}
	if store.failed == nil {
		store.failed = errors.New("the store is closed")
	}
	if store.lock != nil {
		defer store.lock.Close()
	}
	return errors.Join(indexErr, store.log.Close())
}

// A Reader reads one state of the store, which no commit changes while View runs.
type Reader struct{ store *Store }

// CommittedSequence returns the sequence number of the store's last commit, which is 0 for a store without one.
func (reader Reader) CommittedSequence() uint64 { return reader.store.sequence }

// View runs read on the store's state after its last commit.
func (store *Store) View(read func(Reader) error) error {
	store.reading.RLock()
	defer store.reading.RUnlock()
	return read(Reader{store})
}

// value returns a node's value as Get returns it.
func (store *Store) value(currentNode *node) ([]byte, error) {
	return store.appendValue(nil, currentNode)
}

// appendStored appends a node's stored bytes to destination after it reads them from the log and verifies them
// against the checksum that follows them.
func (store *Store) appendStored(destination []byte, currentNode *node) ([]byte, error) {
	start, size := len(destination), int(currentNode.length)+4
	destination = slices.Grow(destination, size)[:start+size]
	if _, err := store.log.ReadAt(destination[start:], currentNode.offset); err != nil {
		return destination[:start], err
	}
	if valueChecksum(currentNode.key, currentNode.version, destination[start:start+int(currentNode.length)]) != binary.BigEndian.Uint32(destination[start+int(currentNode.length):]) {
		return destination[:start], fmt.Errorf("the value of %q in segment %d at offset %d is damaged", currentNode.key, store.segment, currentNode.offset)
	}
	return destination[:start+int(currentNode.length)], nil
}

// Get returns the value of a key and its version, the sequence number of its commit at the put.
func (reader Reader) Get(key []byte) (value []byte, version uint64, found bool, err error) {
	currentNode, found := reader.store.keys.find(string(key))
	if !found {
		return nil, 0, false, nil
	}
	value, err = reader.store.value(currentNode)
	return value, currentNode.version, true, err
}
