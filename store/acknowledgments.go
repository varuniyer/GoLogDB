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
func (a *Acknowledgments) Required() int { return a.required }

// Report records a follower's request on a connection, with the sequence number of its own synced log and the
// primary's committed sequence number. The reported number replaces the follower's earlier one, so a follower
// whose disk was replaced stops holding what it lost. Report returns the follower's state.
func (a *Acknowledgments) Report(identity FollowerIdentity, connection, sequence, committed uint64) byte {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	held, found := a.followers[identity]
	if !found {
		held = &acknowledged{}
		a.followers[identity] = held
	}
	// A follower that reconnects starts over, so it counts as up to date again only when it reaches the primary's sequence.
	held.upToDate = held.upToDate && held.connection == connection
	held.connection, held.sequence, held.lastAliveAt = connection, sequence, a.now()
	held.upToDate = held.upToDate || sequence >= committed
	close(a.changed)
	a.changed = make(chan struct{})
	return a.stateOf(held)
}

// RecordAlive records that a follower's connection is alive, as when the primary answers a request that waited.
func (a *Acknowledgments) RecordAlive(identity FollowerIdentity, connection uint64) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if held, found := a.followers[identity]; found && held.connection == connection {
		held.lastAliveAt = a.now()
	}
}

// RemoveFollower removes a follower whose connection ended, unless the follower already reports on another connection.
func (a *Acknowledgments) RemoveFollower(identity FollowerIdentity, connection uint64) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if held, found := a.followers[identity]; found && held.connection == connection {
		delete(a.followers, identity)
	}
}

func (a *Acknowledgments) stateOf(held *acknowledged) byte {
	if held.upToDate && a.now().Sub(held.lastAliveAt) <= a.liveness {
		return UpToDate
	}
	return Behind
}

// CountUpToDate returns the number of followers that are up to date.
func (a *Acknowledgments) CountUpToDate() int {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	counted := 0
	for _, held := range a.followers {
		if a.stateOf(held) == UpToDate {
			counted++
		}
	}
	return counted
}

// HasEnoughFollowers reports whether enough followers are up to date for a write to start.
func (a *Acknowledgments) HasEnoughFollowers() bool { return a.CountUpToDate() >= a.required }

// Confirmed reports whether required followers hold the log through sequence.
func (a *Acknowledgments) Confirmed(sequence uint64) bool {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	return a.confirmed(sequence)
}

func (a *Acknowledgments) confirmed(sequence uint64) bool {
	holding := 0
	for _, held := range a.followers {
		if held.sequence >= sequence {
			holding++
		}
	}
	return holding >= a.required
}

// Wait returns true once required followers hold the log through sequence, and false after timeout.
func (a *Acknowledgments) Wait(sequence uint64, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		a.mutex.Lock()
		confirmed, changed := a.confirmed(sequence), a.changed
		a.mutex.Unlock()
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
func (a *Acknowledgments) Sequences() []uint64 {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	var sequences []uint64
	for _, held := range a.followers {
		sequences = append(sequences, held.sequence)
	}
	slices.Sort(sequences)
	slices.Reverse(sequences)
	return sequences
}
