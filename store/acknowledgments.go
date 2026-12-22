package store

import (
	"slices"
	"sync"
	"time"
)

// A follower's state in the primary's count, as an operation 21 reply reports it.
const (
	NotCounted = iota
	Behind
	UpToDate
)

// A FollowerIdentity names a follower across its connections.
type FollowerIdentity [16]byte

type acknowledged struct {
	connection  uint64
	sequence    uint64
	lastAliveAt time.Time
	upToDate    bool
}

// Acknowledgments holds, for each follower, the sequence number of the log that the follower last reported as
// synced. A write is confirmed when required followers report a sequence number at or above the write's.
type Acknowledgments struct {
	mutex     sync.Mutex
	required  int
	liveness  time.Duration
	now       func() time.Time
	followers map[FollowerIdentity]*acknowledged
	changed   chan struct{}
}

// NewAcknowledgments makes the table of a primary whose writes wait for required followers. A follower counts as
// up to date while it was alive within liveness of the time that now returns.
func NewAcknowledgments(required int, liveness time.Duration, now func() time.Time) *Acknowledgments {
	return &Acknowledgments{required: required, liveness: liveness, now: now, followers: map[FollowerIdentity]*acknowledged{}, changed: make(chan struct{})}
}

// Required returns the number of followers that a write waits for.
func (acknowledgments *Acknowledgments) Required() int { return acknowledgments.required }

// Report records a follower's request on a connection, with the sequence number of its own synced log and the
// primary's committed sequence number. The reported number replaces the follower's earlier one, so a follower
// whose disk was replaced stops holding what it lost. Report returns the follower's state.
func (acknowledgments *Acknowledgments) Report(identity FollowerIdentity, connection, sequence, committed uint64) byte {
	acknowledgments.mutex.Lock()
	defer acknowledgments.mutex.Unlock()
	held, found := acknowledgments.followers[identity]
	if !found {
		held = &acknowledged{}
		acknowledgments.followers[identity] = held
	}
	// A follower that reconnects starts over, so it counts as up to date again only when it reaches the primary's sequence.
	held.upToDate = held.upToDate && held.connection == connection
	held.connection, held.sequence, held.lastAliveAt = connection, sequence, acknowledgments.now()
	held.upToDate = held.upToDate || sequence >= committed
	close(acknowledgments.changed)
	acknowledgments.changed = make(chan struct{})
	return acknowledgments.stateOf(held)
}

// RecordAlive records that a follower's connection is alive, as when the primary answers a request that waited.
func (acknowledgments *Acknowledgments) RecordAlive(identity FollowerIdentity, connection uint64) {
	acknowledgments.mutex.Lock()
	defer acknowledgments.mutex.Unlock()
	if held, found := acknowledgments.followers[identity]; found && held.connection == connection {
		held.lastAliveAt = acknowledgments.now()
	}
}

// RemoveFollower removes a follower whose connection ended, unless the follower already reports on another connection.
func (acknowledgments *Acknowledgments) RemoveFollower(identity FollowerIdentity, connection uint64) {
	acknowledgments.mutex.Lock()
	defer acknowledgments.mutex.Unlock()
	if held, found := acknowledgments.followers[identity]; found && held.connection == connection {
		delete(acknowledgments.followers, identity)
	}
}

func (acknowledgments *Acknowledgments) stateOf(held *acknowledged) byte {
	if held.upToDate && acknowledgments.now().Sub(held.lastAliveAt) <= acknowledgments.liveness {
		return UpToDate
	}
	return Behind
}

// CountUpToDate returns the number of followers that are up to date.
func (acknowledgments *Acknowledgments) CountUpToDate() int {
	acknowledgments.mutex.Lock()
	defer acknowledgments.mutex.Unlock()
	counted := 0
	for _, held := range acknowledgments.followers {
		if acknowledgments.stateOf(held) == UpToDate {
			counted++
		}
	}
	return counted
}

// HasEnoughFollowers reports whether enough followers are up to date for a write to start.
func (acknowledgments *Acknowledgments) HasEnoughFollowers() bool {
	return acknowledgments.CountUpToDate() >= acknowledgments.required
}

// Confirmed reports whether required followers hold the log through sequence.
func (acknowledgments *Acknowledgments) Confirmed(sequence uint64) bool {
	acknowledgments.mutex.Lock()
	defer acknowledgments.mutex.Unlock()
	return acknowledgments.confirmed(sequence)
}

func (acknowledgments *Acknowledgments) confirmed(sequence uint64) bool {
	holding := 0
	for _, held := range acknowledgments.followers {
		if held.sequence >= sequence {
			holding++
		}
	}
	return holding >= acknowledgments.required
}

// Wait returns true once required followers hold the log through sequence, and false after timeout.
func (acknowledgments *Acknowledgments) Wait(sequence uint64, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		acknowledgments.mutex.Lock()
		confirmed, changed := acknowledgments.confirmed(sequence), acknowledgments.changed
		acknowledgments.mutex.Unlock()
		if confirmed {
			return true
		}
		select {
		case <-changed:
		case <-timer.C:
			return false
		}
	}
}

// Sequences returns each follower's last reported sequence number, highest first.
func (acknowledgments *Acknowledgments) Sequences() []uint64 {
	acknowledgments.mutex.Lock()
	defer acknowledgments.mutex.Unlock()
	var sequences []uint64
	for _, held := range acknowledgments.followers {
		sequences = append(sequences, held.sequence)
	}
	slices.Sort(sequences)
	slices.Reverse(sequences)
	return sequences
}
