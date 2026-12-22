package store

import (
	"slices"
	"sync"
	"testing"
	"time"
)

// A clock is a time that a test advances.
type clock struct {
	mutex sync.Mutex
	at    time.Time
}

func (fakeClock *clock) now() time.Time {
	fakeClock.mutex.Lock()
	defer fakeClock.mutex.Unlock()
	return fakeClock.at
}

func (fakeClock *clock) advance(duration time.Duration) {
	fakeClock.mutex.Lock()
	fakeClock.at = fakeClock.at.Add(duration)
	fakeClock.mutex.Unlock()
}

func newClock() *clock { return &clock{at: time.Unix(1_000_000, 0)} }

var (
	firstFollower  = FollowerIdentity{1}
	secondFollower = FollowerIdentity{2}
)

func TestAReportReplacesTheFollowersSequence(t *testing.T) {
	table := NewAcknowledgments(1, 10*time.Second, newClock().now)
	table.Report(firstFollower, 1, 9, 9)
	if !table.Confirmed(9) {
		t.Fatal("a follower at 9 leaves 9 unconfirmed")
	}
	// A follower whose disk was replaced reports a lower sequence, and the table forgets the higher one.
	table.Report(firstFollower, 1, 3, 9)
	if table.Confirmed(4) || !table.Confirmed(3) {
		t.Fatalf("after a report of 3 the table confirms 4: %v and 3: %v", table.Confirmed(4), table.Confirmed(3))
	}
}

func TestAWriteWaitsForRequiredDistinctFollowers(t *testing.T) {
	table := NewAcknowledgments(2, 10*time.Second, newClock().now)
	table.Report(firstFollower, 1, 5, 5)
	if table.Confirmed(5) {
		t.Fatal("one follower confirms a write that waits for two")
	}
	// The same follower on a second connection is still one follower.
	table.Report(firstFollower, 2, 5, 5)
	if table.Confirmed(5) || len(table.Sequences()) != 1 {
		t.Fatalf("one follower on two connections confirms for two: %v, %v", table.Confirmed(5), table.Sequences())
	}
	table.Report(secondFollower, 3, 4, 5)
	if table.Confirmed(5) || !table.Confirmed(4) {
		t.Fatalf("followers at 5 and 4 confirm 5: %v and 4: %v", table.Confirmed(5), table.Confirmed(4))
	}
	table.Report(secondFollower, 3, 5, 5)
	if !table.Confirmed(5) || table.Confirmed(6) {
		t.Fatalf("followers at 5 and 5 confirm 5: %v and 6: %v", table.Confirmed(5), table.Confirmed(6))
	}
	if got := table.Sequences(); !slices.Equal(got, []uint64{5, 5}) {
		t.Fatalf("the sequences are %v", got)
	}
}

func TestAFollowerCountsOnceItReachesThePrimaryAndWhileItIsAlive(t *testing.T) {
	clock := newClock()
	table := NewAcknowledgments(1, 10*time.Second, clock.now)
	if table.HasEnoughFollowers() {
		t.Fatal("a table without followers has enough followers")
	}
	if state := table.Report(firstFollower, 1, 3, 10); state != Behind || table.HasEnoughFollowers() {
		t.Fatalf("a follower at 3 of 10 is in state %d, enough followers %v", state, table.HasEnoughFollowers())
	}
	if state := table.Report(firstFollower, 1, 10, 10); state != UpToDate || !table.HasEnoughFollowers() {
		t.Fatalf("a follower at 10 of 10 is in state %d, enough followers %v", state, table.HasEnoughFollowers())
	}
	// A follower stays up to date while the primary moves ahead, because it keeps asking.
	clock.advance(9 * time.Second)
	if state := table.Report(firstFollower, 1, 10, 40); state != UpToDate || !table.HasEnoughFollowers() {
		t.Fatalf("a follower behind a moving primary is in state %d", state)
	}
	clock.advance(10 * time.Second)
	if !table.HasEnoughFollowers() {
		t.Fatal("a follower alive 10 seconds ago leaves the count")
	}
	clock.advance(time.Millisecond)
	if table.HasEnoughFollowers() || table.CountUpToDate() != 0 {
		t.Fatal("a follower silent for more than 10 seconds stays in the count")
	}
	table.RecordAlive(firstFollower, 1)
	if !table.HasEnoughFollowers() {
		t.Fatal("an answer to the follower's waiting request does not renew it")
	}
}

func TestAReconnectedFollowerMustCatchUpAgain(t *testing.T) {
	table := NewAcknowledgments(1, 10*time.Second, newClock().now)
	table.Report(firstFollower, 1, 10, 10)
	if state := table.Report(firstFollower, 2, 6, 12); state != Behind || table.HasEnoughFollowers() {
		t.Fatalf("a follower on a new connection at 6 of 12 is in state %d", state)
	}
	if state := table.Report(firstFollower, 2, 12, 12); state != UpToDate {
		t.Fatalf("the follower at 12 of 12 is in state %d", state)
	}
}

func TestRemoveFollowerRemovesTheFollowerOfThatConnectionAlone(t *testing.T) {
	table := NewAcknowledgments(1, 10*time.Second, newClock().now)
	table.Report(firstFollower, 1, 10, 10)
	table.Report(firstFollower, 2, 10, 10)
	table.RemoveFollower(firstFollower, 1)
	if !table.HasEnoughFollowers() {
		t.Fatal("the end of the first connection removed the follower of the second")
	}
	table.RemoveFollower(firstFollower, 2)
	if table.HasEnoughFollowers() || table.Confirmed(1) {
		t.Fatal("a follower stays after its last connection ended")
	}
}

func TestWaitReturnsOnAReportAndAtTheTimeout(t *testing.T) {
	table := NewAcknowledgments(1, 10*time.Second, newClock().now)
	started := time.Now()
	if table.Wait(7, 50*time.Millisecond) || time.Since(started) < 50*time.Millisecond {
		t.Fatal("a wait without a follower returned early or true")
	}
	var waitingGoroutines sync.WaitGroup
	for range 8 {
		waitingGoroutines.Add(1)
		go func() {
			defer waitingGoroutines.Done()
			if !table.Wait(7, 10*time.Second) {
				t.Error("a wait timed out although a follower reported 7")
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	table.Report(firstFollower, 1, 6, 7)
	time.Sleep(20 * time.Millisecond)
	table.Report(firstFollower, 1, 7, 7)
	waitingGoroutines.Wait()
}
