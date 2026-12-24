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

// CacheBytes bounds the decoded tree nodes that a store keeps. CheckpointBytes bounds the changes that a replay holds in
// memory and the values that a checkpoint moves, and LogRetainBytes bounds the segments that a checkpoint keeps before its own.
type Options struct {
	CacheBytes      int
	CheckpointBytes int
	LogRetainBytes  int64
}

var DefaultOptions = Options{CacheBytes: 512 << 20, CheckpointBytes: 128 << 20, LogRetainBytes: 1 << 30}

// A Store is one directory's tree and log. Goroutines lock viewing, checkpointing, writing, reading, and holding in that order.
// checkpointing guards the free pages, value files, what is retired, and the frozen checkpoint. writing guards commits,
// reading guards root, delta, frozen, and the log's place, and holding guards retentions and pinned. failed stops commits.
type Store struct {
	viewing                sync.RWMutex
	checkpointing, writing sync.Mutex
	reading                sync.RWMutex
	options                Options
	directory              string
	files                  fileSystem
	pages                  *pager
	root                   rootRecord
	free                   []uint32
	retired                []retiredPages
	valueFiles             []valueFile
	retiredFiles           []retiredValues
	delta, frozen          *index
	frozenRoot             rootRecord
	frozenDeleted          []byte
	deleted                *deletedKeys
	segment                uint32
	log                    file
	size                   int64
	chainedChecksum        uint32
	sequence               uint64
	marked                 bool
	failed                 error
	changed                chan struct{}
	compression            *compression
	dictionaries           sync.Map
	holding                sync.Mutex
	retentions             map[*Retention]bool
	pinned                 map[uint64]int
	lock                   *os.File
}

// Open opens the store that an existing directory holds, and starts an empty store in a directory without
// one. It replays the log after the last checkpoint, and it returns an error for a log that is damaged
// there, and for a directory that another open store holds, in this process or another.
func Open(directory string, options ...Options) (*Store, error) {
	lock, err := os.Open(directory)
	if err != nil {
		return nil, err
	}
	// The kernel releases the lock when the handle closes, which a process's end does too.
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("another store holds %s: %w", directory, err)
	}
	store, err := openOn(disk{}, directory, options...)
	if err != nil {
		lock.Close()
		return nil, err
	}
	store.lock = lock
	return store, nil
}

func openOn(files fileSystem, directory string, options ...Options) (*Store, error) {
	store := &Store{directory: directory, files: files, options: DefaultOptions, changed: make(chan struct{}), retentions: map[*Retention]bool{}, pinned: map[uint64]int{}}
	if len(options) > 0 {
		store.options = options[0]
	}
	entries, err := files.ReadDirectory(directory)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry, ".tmp") {
			files.Remove(filepath.Join(directory, entry))
		}
	}
	if err := store.load(); err != nil {
		// A load that fails after it took the tree leaves its files open.
		if store.pages != nil {
			store.pages.close()
		}
		if store.log != nil {
			store.log.Close()
		}
		return nil, err
	}
	return store, nil
}

func segmentPath(directory string, segment uint32) string {
	return filepath.Join(directory, fmt.Sprintf("%08d.log", segment))
}

func (store *Store) path(segment uint32) string { return segmentPath(store.directory, segment) }

// logSegments returns the numbers that the names of a directory's segments state, in order. A name that
// ends in .log and is not eight decimal digits is an error.
func logSegments(files fileSystem, directory string) ([]uint32, error) {
	entries, err := files.ReadDirectory(directory)
	if err != nil {
		return nil, err
	}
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
	slices.Sort(segments)
	return segments, nil
}

// followingSegments returns the segments that follow a checkpoint, which must be consecutive.
func followingSegments(segments []uint32, root rootRecord) ([]uint32, error) {
	at, _ := slices.BinarySearch(segments, root.Segment)
	following := segments[at:]
	for i, segment := range following {
		if segment != root.Segment+uint32(i) {
			return nil, fmt.Errorf("the directory lacks the segment %d", root.Segment+uint32(i))
		}
	}
	return following, nil
}

// load reads the last checkpoint and replays the log after it into the store. It leaves the store's earlier files
// to its caller.
func (store *Store) load() (err error) {
	defer guard(&err)
	opened, err := store.files.OpenFile(filepath.Join(store.directory, treeName), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	pages := newPager(store.files, store.directory, opened, store.options.CacheBytes)
	defer func() {
		if store.pages != pages {
			opened.Close()
		}
	}()
	segments, err := logSegments(store.files, store.directory)
	if err != nil {
		return err
	}
	root, found, err := readRoot(pages)
	if err != nil {
		return err
	}
	if !found {
		// A crash during the first open leaves no checkpoint and at most an empty segment.
		for _, segment := range segments {
			logFile, err := store.files.OpenFile(store.path(segment), os.O_RDONLY, 0)
			if err != nil {
				return err
			}
			size, err := logFile.Seek(0, io.SeekEnd)
			logFile.Close()
			if err != nil {
				return err
			}
			if size > 0 {
				return fmt.Errorf("%s holds a log and no checkpoint, so its tree is damaged or missing", store.directory)
			}
		}
		root = rootRecord{Magic: rootMagic, Generation: 1, Pages: 2}
	}
	// The root may be in the page cache alone, after a sync of it that failed or a kill. The write makes it
	// durable before a later checkpoint reuses the pages of the one before it.
	if err := writeRoot(pages, root); err != nil {
		return err
	}
	// The tree, root, free list, value files, and deleted keys change together, so a failed load leaves the earlier ones readable.
	store.free, store.valueFiles, store.deleted = pages.readMeta(root)
	store.pages, store.root = pages, root
	store.delta, store.frozen, store.retired = newIndex(), nil, nil
	store.sequence, store.chainedChecksum, store.marked = root.Sequence, root.Checksum, true
	store.dictionaries.Clear()
	// A crash before a checkpoint publishes its root, or before it removes dead value files, leaves value files
	// that the root does not name.
	entries, err := store.files.ReadDirectory(store.directory)
	if err != nil {
		return err
	}
	var unnamedValueFiles []uint64
	for _, entry := range entries {
		if number, isValues := valueNumber(entry); isValues && !slices.ContainsFunc(store.valueFiles, func(held valueFile) bool { return held.number == number }) {
			unnamedValueFiles = append(unnamedValueFiles, number)
		}
	}
	store.retiredFiles = []retiredValues{{files: unnamedValueFiles}}
	if err := store.reclaim(); err != nil {
		return err
	}
	following, err := followingSegments(segments, root)
	if err != nil {
		return err
	}
	if len(following) == 0 {
		// A replica's copy of a checkpoint leaves older segments, which end before the checkpoint's segment.
		// Their removal is durable before the checkpoint's segment exists, so a later open reads none of them.
		for _, segment := range segments {
			if err := store.files.Remove(store.path(segment)); err != nil {
				return err
			}
		}
		if err := store.files.SyncDirectory(store.directory); err != nil {
			return err
		}
		following = []uint32{root.Segment}
	}
	// named collects the dictionaries that compressed values name.
	named := map[uint32]bool{}
	for i, segment := range following {
		// The store keeps its earlier log until this one is open, so Close and stream reads always find a log.
		logFile, err := store.files.OpenFile(store.path(segment), os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		store.segment, store.log = segment, logFile
		size, err := rewoundSize(logFile)
		if err != nil {
			return err
		}
		// A commit that a crash cut short ends the last segment. Any other bad record, and a failed read, is an
		// error, because the records after it are lost.
		store.size, err = readRecords(logFile, segment, store.chainedChecksum, size, func(record logRecord) error {
			if record.isMarker {
				store.marked = true
				return nil
			}
			for _, currentChange := range record.changes {
				if currentChange.storedBytes != nil && binary.BigEndian.Uint32(currentChange.storedBytes) != 0 {
					named[binary.BigEndian.Uint32(currentChange.storedBytes)] = true
				}
			}
			applyChanges(store.delta, record.changes)
			store.deleted.record(record.changes, record.sequence)
			store.marked, store.chainedChecksum, store.sequence = false, record.chainedChecksum, record.sequence
			return nil
		})
		if err != nil {
			return err
		}
		if i < len(following)-1 {
			if store.size != size || !store.marked {
				return &damageError{segment, store.size, size}
			}
			if err := logFile.Close(); err != nil {
				return err
			}
			// The changes of a long log go into the tree on the way, so they stay within their bound.
			if store.delta.bytes >= store.options.CheckpointBytes {
				store.freeze(segment + 1)
				if err := store.merge(); err != nil {
					return err
				}
			}
			continue
		}
		// The next commit goes in the place of a commit that a crash cut short.
		if err := logFile.Truncate(store.size); err != nil {
			return err
		}
		if _, err := logFile.Seek(store.size, io.SeekStart); err != nil {
			return err
		}
		if err := logFile.Sync(); err != nil {
			return err
		}
		// A crash between a commit's sync and its marker leaves a whole record at the end, which is kept.
		// The marker follows a sync here too, because the record may be in the page cache alone.
		if !store.marked {
			if _, err := logFile.Write(encodeMarker(store.chainedChecksum)); err != nil {
				return err
			}
			if err := logFile.Sync(); err != nil {
				return err
			}
			store.size, store.marked = store.size+headerBytes, true
		}
	}
	for number := range named {
		if _, held := store.find(dictionaryKey(number)); !held {
			return fmt.Errorf("the log is damaged: a value is compressed with the dictionary %d, which the store lacks", number)
		}
	}
	return store.files.SyncDirectory(store.directory)
}

// applyChanges puts a record's changes into a layer, where a delete stays as an item that hides the tree's key.
func applyChanges(keys *index, changes []change) {
	for _, currentChange := range changes {
		if currentChange.isDelete {
			keys.set(currentChange.key, item{isDeleted: true})
			continue
		}
		// The bytes are copied, so the index holds none of the buffer that the record was read into.
		stored := slices.Clone(currentChange.logged())
		keys.set(currentChange.key, item{version: currentChange.version, logged: stored, length: uint32(len(stored)), isCompressed: currentChange.storedBytes != nil})
	}
}

// A closed store refuses every commit.
func (store *Store) Close() error {
	store.viewing.Lock()
	defer store.viewing.Unlock()
	store.checkpointing.Lock()
	defer store.checkpointing.Unlock()
	store.writing.Lock()
	defer store.writing.Unlock()
	store.reading.Lock()
	defer store.reading.Unlock()
	if store.failed == nil {
		store.failed = errors.New("the store is closed")
	}
	if store.lock != nil {
		defer store.lock.Close()
	}
	return errors.Join(store.log.Close(), store.pages.close())
}

// A Reader reads one state of the store, which no commit changes while View runs. Commits and checkpoints
// go on beside it.
type Reader struct{ snapshot }

// CommittedSequence returns the sequence number of the store's last commit, which is 0 for a store without one.
func (reader Reader) CommittedSequence() uint64 { return reader.sequence }

// View runs read on the store's state after its last commit. It returns an error for a damaged page that read reaches.
func (store *Store) View(read func(Reader) error) (err error) {
	store.viewing.RLock()
	defer store.viewing.RUnlock()
	store.reading.RLock()
	store.holding.Lock()
	state := store.current()
	// A pinned generation keeps the pages of its tree.
	store.pinned[state.generation]++
	store.holding.Unlock()
	store.reading.RUnlock()
	defer func() {
		store.holding.Lock()
		defer store.holding.Unlock()
		if store.pinned[state.generation]--; store.pinned[state.generation] == 0 {
			delete(store.pinned, state.generation)
		}
	}()
	defer guard(&err)
	return read(Reader{state})
}

// Get returns the value of a key and its version, the sequence number of its commit at the put.
func (reader Reader) Get(key []byte) (value []byte, version uint64, found bool, err error) {
	name := string(key)
	held, found := reader.find(name)
	if !found {
		return nil, 0, false, nil
	}
	value, err = reader.appendValue(nil, name, held)
	return value, held.version, true, err
}
