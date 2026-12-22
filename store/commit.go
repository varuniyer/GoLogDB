package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"time"
)

// GroupCommitWait is how long a committer that shares one commit among concurrent writers collects writes after the first.
const GroupCommitWait = 2 * time.Millisecond

// A Transaction collects the changes of one commit and reads them back. latest maps each changed key
// to the place of its last change. changedKeys holds the same keys in order once a range check needs them.
type Transaction struct {
	store       *Store
	sequence    uint64
	changes     []change
	latest      map[string]int
	changedKeys *index
}

// Get returns what Reader.Get returns once the transaction's changes so far are committed.
func (t *Transaction) Get(key []byte) (value []byte, version uint64, found bool, err error) {
	if at, changed := t.latest[string(key)]; changed {
		return t.changes[at].value, t.changes[at].version, !t.changes[at].isDelete, nil
	}
	return Reader{t.store}.Get(key)
}

// Version returns the version of a key once the transaction's changes so far are committed, and whether the key is
// found, without reading its value.
func (t *Transaction) Version(key []byte) (version uint64, found bool) {
	if at, changed := t.latest[string(key)]; changed {
		return t.changes[at].version, !t.changes[at].isDelete
	}
	currentNode, found := t.store.keys.find(string(key))
	if !found {
		return 0, false
	}
	return currentNode.version, true
}

// Sequence returns the commit's last sequence number, which is the version of each key that it
// puts next.
func (t *Transaction) Sequence() uint64 { return t.sequence }

// Advance gives the commit the next sequence number too, so a caller that puts one key twice in
// a commit gives each put a version of its own.
func (t *Transaction) Advance() { t.sequence++ }

// Put sets a key's value in the commit.
func (t *Transaction) Put(key, value []byte) {
	t.latest[string(key)] = len(t.changes)
	if t.changedKeys != nil {
		t.changedKeys.set(string(key), 0, 0, 0, false)
	}
	t.changes = append(t.changes, change{key: string(key), value: bytes.Clone(value), version: t.sequence})
}

// Delete removes a key in the commit.
func (t *Transaction) Delete(key []byte) {
	t.latest[string(key)] = len(t.changes)
	if t.changedKeys != nil {
		t.changedKeys.set(string(key), 0, 0, 0, false)
	}
	t.changes = append(t.changes, change{key: string(key), isDelete: true})
}

// Update runs write and commits its changes as one record that starts at the next sequence number. The
// record and its marker are synced when Update returns nil. An error from write commits nothing.
func (s *Store) Update(write func(*Transaction) error) error {
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.failed != nil {
		return s.failed
	}
	t := &Transaction{store: s, sequence: s.sequence + 1, latest: map[string]int{}}
	if err := write(t); err != nil || len(t.changes) == 0 {
		return err
	}
	storedChanges, err := s.compressChanges(t.changes)
	if err != nil {
		return err
	}
	encoded, offsets := encodeRecord(t.sequence, storedChanges, s.chainedChecksum)
	if len(encoded)-headerBytes > math.MaxUint32 {
		return errors.New("the commit is larger than a record's length can state")
	}
	// A failed write or sync leaves the log's end unknown, so the store refuses every later commit.
	if _, err := s.log.Write(encoded); err != nil {
		s.failed = err
		return err
	}
	if err := s.log.Sync(); err != nil {
		s.failed = err
		return err
	}
	chainedChecksum := binary.BigEndian.Uint32(encoded[8:])
	if _, err := s.log.Write(encodeMarker(chainedChecksum)); err != nil {
		s.failed = err
		return err
	}
	if err := s.log.Sync(); err != nil {
		s.failed = err
		return err
	}
	s.reading.Lock()
	applyChanges(&s.keys, storedChanges, offsets, s.size)
	s.size, s.chainedChecksum, s.sequence = s.size+int64(len(encoded))+headerBytes, chainedChecksum, t.sequence
	s.notify()
	s.reading.Unlock()
	s.deleted.record(t.changes, t.sequence)
	return nil
}
