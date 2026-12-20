package main

import (
	"encoding/binary"
	"errors"
	"log"
	"time"

	"gologdb/store"
)

// groupWindow is how long the committer collects writes for one commit, and groupBytes is the
// size of collected requests at which it stops collecting.
const groupWindow, groupBytes = 2 * time.Millisecond, 16 << 20

// A write is a request that changes the store, from a connection of a credential. An
// administrative write names stored keys.
type write struct {
	request request
	from    *credential
	reply   []byte
}

// A submission is the writes that one connection queued, which the committer puts into one commit
// in their order. The committer closes done once each write holds its reply.
type submission struct {
	writes []*write
	size   int
	done   chan struct{}
}

// commitGroups runs without end. It collects submissions for groupWindow from the first one, or
// until they hold groupBytes, and commits them together, so their writes share the commit's syncs.
func (s *server) commitGroups() {
	for {
		group := []*submission{<-s.pending}
		size := group[0].size
		timer := time.NewTimer(groupWindow)
	collect:
		for size < s.limits.groupBytes {
			select {
			case next := <-s.pending:
				group = append(group, next)
				size += next.size
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		// Every lease of the group takes its expiry from this one reading of the clock.
		now := time.Now()
		err := s.store.Update(func(tx *store.Transaction) error {
			first := group[0].writes[0]
			for _, submitted := range group {
				for _, queued := range submitted.writes {
					// Each write takes a sequence number of its own, so a version names one write's value.
					if queued != first {
						tx.Advance()
					}
					queued.reply = apply(tx, queued, now)
				}
			}
			return nil
		})
		if err != nil {
			log.Print("A commit failed: ", err)
		}
		for _, submitted := range group {
			if err != nil {
				for _, queued := range submitted.writes {
					queued.reply = []byte{statusFailed}
				}
			}
			close(submitted.done)
		}
		if err := s.store.CompactIfDue(); err != nil {
			log.Print("A compaction failed: ", err)
		}
	}
}

// apply stages one write in the commit and returns its reply. A write that the store refuses
// leaves the commit as it was before the write.
func apply(tx *store.Transaction, queued *write, now time.Time) []byte {
	if queued.from.revoked.Load() {
		return []byte{statusForbidden}
	}
	r, stored := &queued.request, queued.from.stored
	committed := binary.BigEndian.AppendUint64([]byte{statusOK}, tx.Sequence())
	switch r.operation {
	case opPut, opSetCredential:
		tx.Put(stored(r.key), r.value)
	case opDelete, opDeleteCredential:
		tx.Delete(stored(r.key))
	case opDeleteProjectKeys:
		for _, key := range r.keys {
			tx.Delete(key)
		}
	case opLease:
		expiry, taken, err := tx.Lease(stored(r.key), r.value, time.Duration(r.milliseconds)*time.Millisecond, now)
		if err != nil {
			return refusal(err)
		}
		status := byte(statusRefused)
		if taken {
			status = statusOK
		}
		return binary.BigEndian.AppendUint64([]byte{status}, uint64(expiry.UnixNano()))
	case opTransaction:
		conditions := make([]store.Condition, len(r.conditions))
		for i, required := range r.conditions {
			conditions[i] = store.Condition{Key: stored(required.key), Absent: required.absent, Version: required.version}
		}
		var sums []byte
		applied, err := tx.Batch(conditions, func() error {
			for _, change := range r.effects {
				switch change.operation {
				case effectPut:
					tx.Put(stored(change.key), change.value)
				case effectDelete:
					tx.Delete(stored(change.key))
				case effectAdd:
					sum, err := tx.Add(stored(change.key), change.amount)
					if err != nil {
						return err
					}
					sums = binary.BigEndian.AppendUint64(sums, uint64(sum))
				}
			}
			return nil
		})
		if err != nil {
			return refusal(err)
		}
		if !applied {
			return []byte{statusRefused}
		}
		return append(binary.BigEndian.AppendUint32(committed, uint32(len(sums)/8)), sums...)
	}
	return committed
}

// refusal returns the reply to a request whose store call returned an error. The reply's text is
// a sentence of the server's own, because the store's errors name stored keys, which hold a
// project's prefix.
func refusal(err error) []byte {
	if errors.Is(err, store.ErrCounter) {
		return append([]byte{statusInvalid}, "A counter holds a decimal 64-bit integer, and its sum stays in that range."...)
	}
	if errors.Is(err, store.ErrLease) {
		return append([]byte{statusInvalid}, "The key holds a value that is shorter than a lease."...)
	}
	log.Print("A request failed: ", err)
	return []byte{statusFailed}
}
