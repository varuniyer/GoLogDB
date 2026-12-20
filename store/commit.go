package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
)

// A Transaction collects the changes of one commit and reads them back. latest maps each changed key
// to the place of its last change.
type Transaction struct {
	store    *Store
	sequence uint64
	changes  []change
	latest   map[string]int
}

// Get returns what Reader.Get returns once the transaction's changes so far are committed.
func (t *Transaction) Get(key []byte) (value []byte, version uint64, found bool, err error) {
	if at, changed := t.latest[string(key)]; changed {
		return t.changes[at].value, t.sequence, !t.changes[at].isDelete, nil
	}
	return Reader{t.store}.Get(key)
}

// Put sets a key's value in the commit.
func (t *Transaction) Put(key, value []byte) {
	t.latest[string(key)] = len(t.changes)
	t.changes = append(t.changes, change{key: string(key), value: bytes.Clone(value), version: t.sequence})
}

// Delete removes a key in the commit.
func (t *Transaction) Delete(key []byte) {
	t.latest[string(key)] = len(t.changes)
	t.changes = append(t.changes, change{key: string(key), isDelete: true})
}

// Update runs write and commits its changes as one record under the next sequence number. The record
// and its marker are synced when Update returns nil. An error from write commits nothing.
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
	encoded, offsets := encodeRecord(t.sequence, t.changes, s.chain)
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
	chain := binary.BigEndian.Uint32(encoded[8:])
	if _, err := s.log.Write(encodeMarker(chain)); err != nil {
		s.failed = err
		return err
	}
	if err := s.log.Sync(); err != nil {
		s.failed = err
		return err
	}
	s.reading.Lock()
	s.apply(t.changes, offsets, s.size)
	s.size, s.chain, s.sequence = s.size+int64(len(encoded))+headerBytes, chain, t.sequence
	s.reading.Unlock()
	if s.size > 4*s.keys.liveBytes+compactSlack {
		// The commit holds whatever the compaction does, so the compaction's error is not the commit's.
		if err := s.compact(); err != nil {
			fmt.Fprintln(os.Stderr, "compaction:", err)
		}
	}
	return nil
}
