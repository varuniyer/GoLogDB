package store

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
)

type action int

const (
	actionCreate action = iota
	actionWrite
	actionTruncate
	actionSync
	actionSyncFail
	actionRename
	actionRemove
	actionSyncDirectory
)

var actionNames = [...]string{"create", "write", "truncate", "sync", "syncfail", "rename", "remove", "syncdir"}

type operation struct {
	action action
	inode  int
	name   string
	to     string
	offset int64
	data   []byte
	size   int64
}

func (performed operation) String() string {
	switch performed.action {
	case actionWrite:
		return fmt.Sprintf("write(inode %d, offset %d, %d bytes)", performed.inode, performed.offset, len(performed.data))
	case actionTruncate:
		return fmt.Sprintf("truncate(inode %d, %d)", performed.inode, performed.size)
	case actionRename:
		return fmt.Sprintf("rename(%s, %s, inode %d)", performed.name, performed.to, performed.inode)
	case actionCreate, actionRemove:
		return fmt.Sprintf("%s(%s, inode %d)", actionNames[performed.action], performed.name, performed.inode)
	case actionSync, actionSyncFail:
		return fmt.Sprintf("%s(inode %d)", actionNames[performed.action], performed.inode)
	}
	return actionNames[performed.action]
}

type inode struct {
	id         int
	data       []byte
	syncFailed bool
	readers    int
}

// A call is one call that a fault can replace. Its name is write, sync, rename, syncdir, truncate,
// open, remove, read, readat, or readdir, and index counts the calls of that name from 0. isLog and
// isValues are set when the file has a name that ends in .log or .val.
type call struct {
	name            string
	index           int
	isLog, isValues bool
}

// A fault is what a call returns in place of its result. A write with keepsHalf set writes the first
// half of its bytes before it fails, and a rename with applied set takes effect before it fails.
type fault struct {
	err       error
	keepsHalf bool
	applied   bool
}

var errPowerCut = errors.New("the power is cut")

// A memoryFileSystem is the test double for fileSystem. It holds one directory in memory, lists every operation
// that changes the disk, and injects faults. With cutting set, the power is cut after cutAt
// operations. retried holds each sync that followed a failed sync of the same file, and handles counts the open ones.
type memoryFileSystem struct {
	mutex      sync.Mutex
	names      map[string]*inode
	initial    map[string][]byte
	next       int
	operations []operation
	counts     map[string]int
	inject     func(call) *fault
	triggered  []call
	cutting    bool
	cutAt      int
	stopped    bool
	retried    []string
	handles    int
}

func newMemoryFileSystem(files map[string][]byte) *memoryFileSystem {
	memory := &memoryFileSystem{names: map[string]*inode{}, initial: map[string][]byte{}, counts: map[string]int{}}
	sorted := make([]string, 0, len(files))
	for name := range files {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	for _, name := range sorted {
		memory.initial[name] = append([]byte(nil), files[name]...)
		memory.names[name] = &inode{id: memory.next, data: append([]byte(nil), files[name]...)}
		memory.next++
	}
	return memory
}

// begin counts a call and returns the fault that replaces it, if any. The caller holds mutex.
func (memory *memoryFileSystem) begin(name string, target *inode) *fault {
	if memory.stopped {
		return &fault{err: errPowerCut}
	}
	faultCall := call{name: name, index: memory.counts[name]}
	memory.counts[name]++
	if target != nil {
		for held, at := range memory.names {
			if at == target {
				faultCall.isLog = faultCall.isLog || strings.HasSuffix(held, ".log")
				faultCall.isValues = faultCall.isValues || strings.HasSuffix(held, ".val")
			}
		}
	}
	if memory.inject != nil {
		if injected := memory.inject(faultCall); injected != nil {
			memory.triggered = append(memory.triggered, faultCall)
			return injected
		}
	}
	return nil
}

func (memory *memoryFileSystem) record(performed operation) {
	memory.operations = append(memory.operations, performed)
	if memory.cutting && len(memory.operations) >= memory.cutAt {
		memory.stopped = true
	}
}

func (memory *memoryFileSystem) operationCount() int {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	return len(memory.operations)
}

// volatile returns what a process that restarts without a power cut finds.
func (memory *memoryFileSystem) volatile() map[string][]byte {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	files := map[string][]byte{}
	for name, at := range memory.names {
		files[name] = append([]byte(nil), at.data...)
	}
	return files
}

// restarted clears what a process holds. A restart is a new process on the same disk, which may
// sync every file, while a reopen is a close and an open by one process.
func (memory *memoryFileSystem) restarted() {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	for _, at := range memory.names {
		at.syncFailed = false
	}
}

type memoryFile struct {
	m              *memoryFileSystem
	at             *inode
	name           string
	offset         int64
	closed, shared bool
}

// Share and Shared stand in for the advisory locks of the disk: a mark lasts until its handle closes.
func (memory *memoryFileSystem) Share(opened file) error {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	handle := opened.(*memoryFile)
	handle.shared = true
	handle.at.readers++
	return nil
}

func (memory *memoryFileSystem) Shared(opened file) bool {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	return opened.(*memoryFile).at.readers > 0
}

func (handle *memoryFile) WriteAt(from []byte, offset int64) (int, error) {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	return handle.write(from, offset)
}

func (memory *memoryFileSystem) OpenFile(name string, flag int, mode os.FileMode) (file, error) {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	base := filepath.Base(name)
	at := memory.names[base]
	if injected := memory.begin("open", at); injected != nil {
		return nil, injected.err
	}
	if at != nil && flag&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL {
		return nil, os.ErrExist
	}
	if at == nil {
		if flag&os.O_CREATE == 0 {
			return nil, os.ErrNotExist
		}
		at = &inode{id: memory.next}
		memory.next++
		memory.names[base] = at
		memory.record(operation{action: actionCreate, inode: at.id, name: base})
	} else if flag&os.O_TRUNC != 0 && len(at.data) > 0 {
		at.data = nil
		memory.record(operation{action: actionTruncate, inode: at.id})
	}
	memory.handles++
	return &memoryFile{m: memory, at: at, name: base}, nil
}

func (memory *memoryFileSystem) Rename(from, to string) error {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	from, to = filepath.Base(from), filepath.Base(to)
	at := memory.names[from]
	injected := memory.begin("rename", at)
	if injected != nil && !injected.applied {
		return injected.err
	}
	if at == nil {
		return os.ErrNotExist
	}
	delete(memory.names, from)
	memory.names[to] = at
	memory.record(operation{action: actionRename, inode: at.id, name: from, to: to})
	if injected != nil {
		return injected.err
	}
	return nil
}

func (memory *memoryFileSystem) Remove(name string) error {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	base := filepath.Base(name)
	at := memory.names[base]
	if injected := memory.begin("remove", at); injected != nil {
		return injected.err
	}
	if at == nil {
		return os.ErrNotExist
	}
	delete(memory.names, base)
	memory.record(operation{action: actionRemove, inode: at.id, name: base})
	return nil
}

func (memory *memoryFileSystem) ReadDirectory(directory string) ([]string, error) {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	if injected := memory.begin("readdir", nil); injected != nil {
		return nil, injected.err
	}
	names := make([]string, 0, len(memory.names))
	for name := range memory.names {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (memory *memoryFileSystem) SyncDirectory(directory string) error {
	memory.mutex.Lock()
	defer memory.mutex.Unlock()
	if injected := memory.begin("syncdir", nil); injected != nil {
		return injected.err
	}
	memory.record(operation{action: actionSyncDirectory})
	return nil
}

func (handle *memoryFile) Read(to []byte) (int, error) {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	if handle.closed {
		return 0, os.ErrClosed
	}
	if injected := handle.m.begin("read", handle.at); injected != nil {
		return 0, injected.err
	}
	if handle.offset >= int64(len(handle.at.data)) {
		return 0, io.EOF
	}
	n := copy(to, handle.at.data[handle.offset:])
	handle.offset += int64(n)
	return n, nil
}

func (handle *memoryFile) ReadAt(to []byte, offset int64) (int, error) {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	if handle.closed {
		return 0, os.ErrClosed
	}
	if injected := handle.m.begin("readat", handle.at); injected != nil {
		return 0, injected.err
	}
	if len(to) == 0 {
		return 0, nil
	}
	if offset >= int64(len(handle.at.data)) {
		return 0, io.EOF
	}
	n := copy(to, handle.at.data[offset:])
	if n < len(to) {
		return n, io.EOF
	}
	return n, nil
}

func (handle *memoryFile) Write(from []byte) (int, error) {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	written, err := handle.write(from, handle.offset)
	handle.offset += int64(written)
	return written, err
}

// The caller of write holds the file system's mutex.
func (handle *memoryFile) write(from []byte, offset int64) (int, error) {
	if handle.closed {
		return 0, os.ErrClosed
	}
	injected := handle.m.begin("write", handle.at)
	if injected != nil {
		written := 0
		if injected.keepsHalf {
			written = len(from) / 2
		}
		from = from[:written]
	}
	if len(from) > 0 {
		handle.at.data = writeAt(handle.at.data, offset, from)
		handle.m.record(operation{action: actionWrite, inode: handle.at.id, offset: offset, data: append([]byte(nil), from...)})
	}
	if injected != nil {
		return len(from), injected.err
	}
	return len(from), nil
}

func (handle *memoryFile) Seek(offset int64, whence int) (int64, error) {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	if handle.m.stopped {
		return 0, errPowerCut
	}
	switch whence {
	case io.SeekStart:
		handle.offset = offset
	case io.SeekCurrent:
		handle.offset += offset
	case io.SeekEnd:
		handle.offset = int64(len(handle.at.data)) + offset
	}
	return handle.offset, nil
}

func (handle *memoryFile) Sync() error {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	if handle.closed {
		return os.ErrClosed
	}
	if injected := handle.m.begin("sync", handle.at); injected != nil {
		if injected.err != errPowerCut {
			handle.at.syncFailed = true
			handle.m.record(operation{action: actionSyncFail, inode: handle.at.id})
		}
		return injected.err
	}
	if handle.at.syncFailed {
		handle.m.retried = append(handle.m.retried, handle.name)
	}
	handle.m.record(operation{action: actionSync, inode: handle.at.id})
	return nil
}

func (handle *memoryFile) Truncate(size int64) error {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	if handle.closed {
		return os.ErrClosed
	}
	if injected := handle.m.begin("truncate", handle.at); injected != nil {
		return injected.err
	}
	if size == int64(len(handle.at.data)) {
		return nil
	}
	handle.at.data = resize(handle.at.data, size)
	handle.m.record(operation{action: actionTruncate, inode: handle.at.id, size: size})
	return nil
}

func (handle *memoryFile) Close() error {
	handle.m.mutex.Lock()
	defer handle.m.mutex.Unlock()
	if handle.shared && !handle.closed {
		handle.at.readers--
	}
	if !handle.closed {
		handle.m.handles--
	}
	handle.closed = true
	return nil
}

func resize(data []byte, size int64) []byte {
	if size <= int64(len(data)) {
		return data[:size]
	}
	return append(data, make([]byte, size-int64(len(data)))...)
}

func writeAt(data []byte, offset int64, from []byte) []byte {
	if end := offset + int64(len(from)); end > int64(len(data)) {
		data = resize(data, end)
	}
	copy(data[offset:], from)
	return data
}

var (
	errDiskFault = &os.PathError{Op: "test", Path: "injected", Err: syscall.EIO}
	errNoSpace   = &os.PathError{Op: "test", Path: "injected", Err: syscall.ENOSPC}
)
