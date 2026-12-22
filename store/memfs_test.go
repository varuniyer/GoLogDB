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

func (o operation) String() string {
	switch o.action {
	case actionWrite:
		return fmt.Sprintf("write(inode %d, offset %d, %d bytes)", o.inode, o.offset, len(o.data))
	case actionTruncate:
		return fmt.Sprintf("truncate(inode %d, %d)", o.inode, o.size)
	case actionRename:
		return fmt.Sprintf("rename(%s, %s, inode %d)", o.name, o.to, o.inode)
	case actionCreate, actionRemove:
		return fmt.Sprintf("%s(%s, inode %d)", actionNames[o.action], o.name, o.inode)
	case actionSync, actionSyncFail:
		return fmt.Sprintf("%s(inode %d)", actionNames[o.action], o.inode)
	}
	return actionNames[o.action]
}

type inode struct {
	id         int
	data       []byte
	syncFailed bool
}

// A call is one call that a fault can replace. Its name is write, sync, rename, syncdir, truncate,
// open, remove, read, readat, or readdir, and index counts the calls of that name from 0. isLog is
// set when the file has a name that ends in .log.
type call struct {
	name  string
	index int
	isLog bool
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
// operations. retried holds each sync that followed a failed sync of the same file.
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
}

func newMemoryFileSystem(files map[string][]byte) *memoryFileSystem {
	m := &memoryFileSystem{names: map[string]*inode{}, initial: map[string][]byte{}, counts: map[string]int{}}
	sorted := make([]string, 0, len(files))
	for name := range files {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	for _, name := range sorted {
		m.initial[name] = append([]byte(nil), files[name]...)
		m.names[name] = &inode{id: m.next, data: append([]byte(nil), files[name]...)}
		m.next++
	}
	return m
}

// begin counts a call and returns the fault that replaces it, if any. The caller holds mutex.
func (m *memoryFileSystem) begin(name string, target *inode) *fault {
	if m.stopped {
		return &fault{err: errPowerCut}
	}
	c := call{name: name, index: m.counts[name]}
	m.counts[name]++
	if target != nil {
		for held, at := range m.names {
			if at == target && strings.HasSuffix(held, ".log") {
				c.isLog = true
			}
		}
	}
	if m.inject != nil {
		if injected := m.inject(c); injected != nil {
			m.triggered = append(m.triggered, c)
			return injected
		}
	}
	return nil
}

func (m *memoryFileSystem) record(o operation) {
	m.operations = append(m.operations, o)
	if m.cutting && len(m.operations) >= m.cutAt {
		m.stopped = true
	}
}

func (m *memoryFileSystem) operationCount() int {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return len(m.operations)
}

// volatile returns what a process that restarts without a power cut finds.
func (m *memoryFileSystem) volatile() map[string][]byte {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	files := map[string][]byte{}
	for name, at := range m.names {
		files[name] = append([]byte(nil), at.data...)
	}
	return files
}

// restarted clears what a process holds. A restart is a new process on the same disk, which may
// sync every file, while a reopen is a close and an open by one process.
func (m *memoryFileSystem) restarted() {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for _, at := range m.names {
		at.syncFailed = false
	}
}

type memoryFile struct {
	m      *memoryFileSystem
	at     *inode
	name   string
	offset int64
	closed bool
}

func (m *memoryFileSystem) OpenFile(name string, flag int, mode os.FileMode) (file, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	base := filepath.Base(name)
	at := m.names[base]
	if injected := m.begin("open", at); injected != nil {
		return nil, injected.err
	}
	if at != nil && flag&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL {
		return nil, os.ErrExist
	}
	if at == nil {
		if flag&os.O_CREATE == 0 {
			return nil, os.ErrNotExist
		}
		at = &inode{id: m.next}
		m.next++
		m.names[base] = at
		m.record(operation{action: actionCreate, inode: at.id, name: base})
	} else if flag&os.O_TRUNC != 0 && len(at.data) > 0 {
		at.data = nil
		m.record(operation{action: actionTruncate, inode: at.id})
	}
	return &memoryFile{m: m, at: at, name: base}, nil
}

func (m *memoryFileSystem) Rename(from, to string) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	from, to = filepath.Base(from), filepath.Base(to)
	at := m.names[from]
	injected := m.begin("rename", at)
	if injected != nil && !injected.applied {
		return injected.err
	}
	if at == nil {
		return os.ErrNotExist
	}
	delete(m.names, from)
	m.names[to] = at
	m.record(operation{action: actionRename, inode: at.id, name: from, to: to})
	if injected != nil {
		return injected.err
	}
	return nil
}

func (m *memoryFileSystem) Remove(name string) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	base := filepath.Base(name)
	at := m.names[base]
	if injected := m.begin("remove", at); injected != nil {
		return injected.err
	}
	if at == nil {
		return os.ErrNotExist
	}
	delete(m.names, base)
	m.record(operation{action: actionRemove, inode: at.id, name: base})
	return nil
}

func (m *memoryFileSystem) ReadDirectory(directory string) ([]string, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if injected := m.begin("readdir", nil); injected != nil {
		return nil, injected.err
	}
	names := make([]string, 0, len(m.names))
	for name := range m.names {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

func (m *memoryFileSystem) SyncDirectory(directory string) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if injected := m.begin("syncdir", nil); injected != nil {
		return injected.err
	}
	m.record(operation{action: actionSyncDirectory})
	return nil
}

func (f *memoryFile) Read(to []byte) (int, error) {
	f.m.mutex.Lock()
	defer f.m.mutex.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if injected := f.m.begin("read", f.at); injected != nil {
		return 0, injected.err
	}
	if f.offset >= int64(len(f.at.data)) {
		return 0, io.EOF
	}
	n := copy(to, f.at.data[f.offset:])
	f.offset += int64(n)
	return n, nil
}

func (f *memoryFile) ReadAt(to []byte, offset int64) (int, error) {
	f.m.mutex.Lock()
	defer f.m.mutex.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if injected := f.m.begin("readat", f.at); injected != nil {
		return 0, injected.err
	}
	if len(to) == 0 {
		return 0, nil
	}
	if offset >= int64(len(f.at.data)) {
		return 0, io.EOF
	}
	n := copy(to, f.at.data[offset:])
	if n < len(to) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memoryFile) Write(from []byte) (int, error) {
	f.m.mutex.Lock()
	defer f.m.mutex.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	injected := f.m.begin("write", f.at)
	if injected != nil {
		written := 0
		if injected.keepsHalf {
			written = len(from) / 2
		}
		from = from[:written]
	}
	if len(from) > 0 {
		f.at.data = writeAt(f.at.data, f.offset, from)
		f.m.record(operation{action: actionWrite, inode: f.at.id, offset: f.offset, data: append([]byte(nil), from...)})
		f.offset += int64(len(from))
	}
	if injected != nil {
		return len(from), injected.err
	}
	return len(from), nil
}

func (f *memoryFile) Seek(offset int64, whence int) (int64, error) {
	f.m.mutex.Lock()
	defer f.m.mutex.Unlock()
	if f.m.stopped {
		return 0, errPowerCut
	}
	switch whence {
	case io.SeekStart:
		f.offset = offset
	case io.SeekCurrent:
		f.offset += offset
	case io.SeekEnd:
		f.offset = int64(len(f.at.data)) + offset
	}
	return f.offset, nil
}

func (f *memoryFile) Sync() error {
	f.m.mutex.Lock()
	defer f.m.mutex.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	if injected := f.m.begin("sync", f.at); injected != nil {
		if injected.err != errPowerCut {
			f.at.syncFailed = true
			f.m.record(operation{action: actionSyncFail, inode: f.at.id})
		}
		return injected.err
	}
	if f.at.syncFailed {
		f.m.retried = append(f.m.retried, f.name)
	}
	f.m.record(operation{action: actionSync, inode: f.at.id})
	return nil
}

func (f *memoryFile) Truncate(size int64) error {
	f.m.mutex.Lock()
	defer f.m.mutex.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	if injected := f.m.begin("truncate", f.at); injected != nil {
		return injected.err
	}
	if size == int64(len(f.at.data)) {
		return nil
	}
	f.at.data = resize(f.at.data, size)
	f.m.record(operation{action: actionTruncate, inode: f.at.id, size: size})
	return nil
}

func (f *memoryFile) Close() error {
	f.m.mutex.Lock()
	defer f.m.mutex.Unlock()
	f.closed = true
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
