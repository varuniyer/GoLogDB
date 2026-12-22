package store

import (
	"fmt"
	"maps"
	"math/bits"
	"math/rand/v2"
	"testing"
	"time"
)

// A delivery is what a schedule does to one chunk or one report: it arrives, it is lost, it arrives after a number
// of later events, or it arrives twice.
type delivery int

const (
	arrives delivery = iota
	isLost
	isDelayed
	arrivesTwice
)

// A schedule decides the delivery of the n-th chunk and the n-th report of a run.
type schedule struct {
	name   string
	chunk  func(n int) delivery
	report func(n int) delivery
}

func schedules(seed uint64) []schedule {
	random := rand.New(rand.NewPCG(seed, 7))
	var deliveries []delivery
	for range 4096 {
		deliveries = append(deliveries, delivery(random.IntN(4)))
	}
	always := func(int) delivery { return arrives }
	return []schedule{
		{"prompt", always, always},
		{"slow follower", func(n int) delivery {
			if n%3 == 0 {
				return arrives
			}
			return isLost
		}, always},
		{"lost reports", always, func(n int) delivery {
			if n%2 == 0 {
				return isLost
			}
			return arrives
		}},
		{"delayed reports", always, func(int) delivery { return isDelayed }},
		{"duplicated reports", always, func(int) delivery { return arrivesTwice }},
		{"partition", func(n int) delivery {
			if n >= 12 && n < 40 {
				return isLost
			}
			return arrives
		}, func(n int) delivery {
			if n >= 12 && n < 40 {
				return isLost
			}
			return arrives
		}},
		{"random", func(n int) delivery { return deliveries[n%len(deliveries)] % 2 }, func(n int) delivery { return deliveries[(n+1)%len(deliveries)] }},
	}
}

// A rule is the point at which a follower reports a sequence number, which decides what an acknowledgment proves.
type rule int

const (
	// reportAfterAppend reports the sequence number of the follower's stored log once AppendLog returned.
	reportAfterAppend rule = iota
	// reportBeforeAppend reports the sequence number of a chunk before AppendLog writes it.
	reportBeforeAppend
	// reportSegmentCopyPosition reports the sequence number of a segment copy's temporary file.
	reportSegmentCopyPosition
	// acknowledgeAtCommit acknowledges each commit as the primary's commit returns.
	acknowledgeAtCommit
)

// A simulatedFollower is a follower store on a disk of its own, with the segment copy that it receives.
type simulatedFollower struct {
	memory      *memoryFileSystem
	store       *Store
	identity    FollowerIdentity
	segmentCopy *SegmentCopy
}

// A followedCommit is a commit that changed the primary's store. It holds the commit's sequence number, the model
// after it, and each follower's operation count when the followers acknowledged it.
type followedCommit struct {
	through               uint64
	after                 map[string]string
	acknowledged          bool
	acknowledgedFollowers []int
}

// An eventState is the state of a run between two events: each follower's files and how many commits were acknowledged.
type eventState struct {
	followers           []map[string][]byte
	acknowledgedThrough int
}

// A run is a workload on a primary and its followers under a schedule.
type run struct {
	t           *testing.T
	required    int
	rule        rule
	schedule    schedule
	primaryMem  *memoryFileSystem
	primary     *Store
	followers   []*simulatedFollower
	acks        *Acknowledgments
	commits     []followedCommit
	eventStates []eventState
	delayed     []func()
	events      int
	chunks      int
	reports     int
	model       map[string]string
	connections uint64
}

func newRun(t *testing.T, followers, required int, commitRule rule, commitSchedule schedule, wrap func(*memoryFileSystem) fileSystem) *run {
	primaryMem := newMemoryFileSystem(nil)
	primary, err := openOn(primaryMem, "d")
	if err != nil {
		t.Fatal(err)
	}
	synchronousRun := &run{t: t, required: required, rule: commitRule, schedule: commitSchedule, primaryMem: primaryMem, primary: primary, model: map[string]string{}, connections: 1}
	synchronousRun.acks = NewAcknowledgments(required, time.Hour, newClock().now)
	for i := range followers {
		memory := newMemoryFileSystem(nil)
		files := wrap(memory)
		opened, err := openOn(files, "d")
		if err != nil {
			t.Fatal(err)
		}
		synchronousRun.followers = append(synchronousRun.followers, &simulatedFollower{memory: memory, store: opened, identity: FollowerIdentity{byte(i + 1)}})
	}
	synchronousRun.record()
	return synchronousRun
}

func (synchronousRun *run) record() {
	state := eventState{acknowledgedThrough: synchronousRun.acknowledgedThrough()}
	for _, follower := range synchronousRun.followers {
		state.followers = append(state.followers, follower.memory.volatile())
	}
	synchronousRun.eventStates = append(synchronousRun.eventStates, state)
}

func (synchronousRun *run) acknowledgedThrough() (count int) {
	for i, commit := range synchronousRun.commits {
		if commit.acknowledged {
			count = i + 1
		}
	}
	return count
}

func (synchronousRun *run) acknowledge() {
	for i := range synchronousRun.commits {
		commit := &synchronousRun.commits[i]
		if commit.acknowledged || !synchronousRun.acks.Confirmed(commit.through) {
			continue
		}
		synchronousRun.markAcknowledged(commit)
	}
}

func (synchronousRun *run) markAcknowledged(commit *followedCommit) {
	commit.acknowledged = true
	for _, follower := range synchronousRun.followers {
		commit.acknowledgedFollowers = append(commit.acknowledgedFollowers, follower.memory.operationCount())
	}
}

func (synchronousRun *run) deliverReport(follower *simulatedFollower, sequence uint64) {
	committed, _ := synchronousRun.primaryCommitted()
	synchronousRun.acks.Report(follower.identity, synchronousRun.connections, sequence, committed)
	synchronousRun.acknowledge()
}

func (synchronousRun *run) primaryCommitted() (uint64, bool) {
	position, err := synchronousRun.primary.LogPosition()
	return position.Sequence, err == nil
}

func (synchronousRun *run) sendReport(follower *simulatedFollower, sequence uint64) {
	n := synchronousRun.reports
	synchronousRun.reports++
	switch synchronousRun.schedule.report(n) {
	case arrives:
		synchronousRun.deliverReport(follower, sequence)
	case isLost:
	case isDelayed:
		synchronousRun.delayed = append(synchronousRun.delayed, func() { synchronousRun.deliverReport(follower, sequence) })
	case arrivesTwice:
		synchronousRun.deliverReport(follower, sequence)
		synchronousRun.delayed = append(synchronousRun.delayed, func() { synchronousRun.deliverReport(follower, sequence) })
	}
}

func (synchronousRun *run) advanceClock() {
	synchronousRun.events++
	if len(synchronousRun.delayed) > 0 && synchronousRun.events%2 == 0 {
		deliver := synchronousRun.delayed[0]
		synchronousRun.delayed = synchronousRun.delayed[1:]
		deliver()
	}
	synchronousRun.record()
}

// stepFollower lets a follower take one chunk of the primary's log, or one chunk of a segment copy.
func (synchronousRun *run) stepFollower(follower *simulatedFollower) {
	n := synchronousRun.chunks
	synchronousRun.chunks++
	if synchronousRun.schedule.chunk(n) == isLost {
		return
	}
	if follower.segmentCopy != nil {
		segmentCopy := follower.segmentCopy
		_, size, tail := segmentCopy.Position()
		part, err := synchronousRun.primary.ReadLog(segmentCopy.segment, size, tail, 200)
		if err != nil {
			synchronousRun.t.Fatal(err)
		}
		if part.State != LogData || len(part.Data) == 0 {
			segmentCopy.Abort()
			follower.segmentCopy = nil
			return
		}
		if err := segmentCopy.Append(part.Data); err != nil {
			synchronousRun.t.Fatal(err)
		}
		if synchronousRun.rule == reportSegmentCopyPosition {
			synchronousRun.sendReport(follower, segmentCopy.sequence)
		}
		if segmentCopy.Complete() {
			if err := segmentCopy.Finish(); err != nil {
				synchronousRun.t.Fatal(err)
			}
			follower.segmentCopy = nil
			synchronousRun.reportStored(follower)
		}
		return
	}
	position, err := follower.store.LogPosition()
	if err != nil {
		synchronousRun.t.Fatal(err)
	}
	read, err := synchronousRun.primary.ReadLog(position.Segment, position.Size, position.Tail, 200)
	if err != nil {
		synchronousRun.t.Fatal(err)
	}
	switch read.State {
	case LogDiverged:
		synchronousRun.t.Fatal("a follower's log diverged from the primary's")
	case LogSegmentGone:
		var err error
		if follower.segmentCopy, err = follower.store.BeginSegmentCopy(read.Segment); err != nil {
			synchronousRun.t.Fatal(err)
		}
		return
	}
	if len(read.Data) == 0 {
		return
	}
	if synchronousRun.rule == reportBeforeAppend {
		synchronousRun.sendReport(follower, read.Sequence)
	}
	if err := follower.store.AppendLog(read.Data); err != nil {
		synchronousRun.t.Fatal(err)
	}
	synchronousRun.reportStored(follower)
	return
}

// reportStored reports the sequence number of the follower's stored log, which a rule that reports elsewhere skips.
func (synchronousRun *run) reportStored(follower *simulatedFollower) {
	if synchronousRun.rule != reportAfterAppend {
		return
	}
	position, err := follower.store.LogPosition()
	if err != nil {
		synchronousRun.t.Fatal(err)
	}
	synchronousRun.sendReport(follower, position.Sequence)
}

func (synchronousRun *run) work(steps []step) {
	synchronousRun.advance(steps)
	synchronousRun.drain()
}

func (synchronousRun *run) advance(steps []step) {
	for _, workloadStep := range steps {
		var err error
		if workloadStep.name == "reopen" {
			// A restart empties the primary's acknowledgments, and the followers report again.
			synchronousRun.acks = NewAcknowledgments(synchronousRun.required, time.Hour, newClock().now)
			synchronousRun.connections++
		}
		synchronousRun.primary, err = runStep(synchronousRun.primary, synchronousRun.primaryMem, workloadStep)
		if err == errCondition {
			err = nil
		}
		if err != nil {
			synchronousRun.t.Fatal(err)
		}
		if workloadStep.name == "commit" && applyStep(synchronousRun.model, workloadStep) {
			if sequence, _ := synchronousRun.primaryCommitted(); len(synchronousRun.commits) == 0 || synchronousRun.commits[len(synchronousRun.commits)-1].through != sequence {
				synchronousRun.commits = append(synchronousRun.commits, followedCommit{through: sequence, after: maps.Clone(synchronousRun.model)})
				if synchronousRun.rule == acknowledgeAtCommit {
					synchronousRun.markAcknowledged(&synchronousRun.commits[len(synchronousRun.commits)-1])
				}
			}
		}
		synchronousRun.advanceClock()
		for _, follower := range synchronousRun.followers {
			for range 3 {
				synchronousRun.stepFollower(follower)
				synchronousRun.advanceClock()
			}
		}
	}
}

func (synchronousRun *run) drain() {
	for round := 0; round < 400 && (len(synchronousRun.delayed) > 0 || round < 40); round++ {
		for _, follower := range synchronousRun.followers {
			synchronousRun.stepFollower(follower)
		}
		synchronousRun.advanceClock()
	}
}

// allowedWhenAcknowledged returns the contents that a follower may hold when it must hold the commit at position.
func (synchronousRun *run) allowedWhenAcknowledged(position int) []map[string]string {
	var allowed []map[string]string
	if position == 0 {
		allowed = append(allowed, map[string]string{})
	}
	for i := max(position, 1); i <= len(synchronousRun.commits); i++ {
		allowed = append(allowed, synchronousRun.commits[i-1].after)
	}
	return allowed
}

// checkEventStates requires that after each event state the follower with the most of the log, which a failover promotes,
// holds every acknowledged commit. It returns the number of violations.
func (synchronousRun *run) checkEventStates(report func(string, ...any)) (violations int) {
	for i, state := range synchronousRun.eventStates {
		for j, files := range state.followers {
			if synchronousRun.required != len(synchronousRun.followers) && j > 0 {
				continue
			}
			if _, err := recovered(files, synchronousRun.allowedWhenAcknowledged(state.acknowledgedThrough)); err != nil {
				if violations++; violations <= 4 {
					report("event state %d of %d, follower %d, %d commits acknowledged: %v", i, len(synchronousRun.eventStates), j, state.acknowledgedThrough, err)
				}
			}
		}
	}
	return violations
}

// checkFollowerCuts cuts the power of each follower after every prefix of its operations and requires that the
// follower alone holds each commit that was acknowledged by then. It applies when every follower is required.
func (synchronousRun *run) checkFollowerCuts(report func(string, ...any), limit int) (violations, states int) {
	for j, follower := range synchronousRun.followers {
		base := newPowerCutBase(nil)
		for n := 0; n <= len(follower.memory.operations); n++ {
			if n > 0 {
				base.advance(follower.memory.operations[n-1])
			}
			acknowledgedThrough := 0
			for i, commit := range synchronousRun.commits {
				if commit.acknowledged && commit.acknowledgedFollowers[j] <= n {
					acknowledgedThrough = i + 1
				}
			}
			base.states(rand.New(rand.NewPCG(uint64(j), uint64(n))), limit, func(files map[string][]byte, description string) {
				states++
				if _, err := recovered(files, synchronousRun.allowedWhenAcknowledged(acknowledgedThrough)); err != nil {
					if violations++; violations <= 4 {
						report("follower %d cut after operation %d of %d, %d commits acknowledged, state [%s]: %v", j, n, len(follower.memory.operations), acknowledgedThrough, description, err)
					}
				}
			})
		}
	}
	return violations, states
}

func TestSynchronousPowerCutPoints(t *testing.T) {
	var eventStates, followerStates int
	for seed := uint64(1); seed <= 2; seed++ {
		for _, commitSchedule := range schedules(seed) {
			synchronousRun := newRun(t, 1, 1, reportAfterAppend, commitSchedule, func(memory *memoryFileSystem) fileSystem { return memory })
			synchronousRun.work(workload(seed))
			if violations := synchronousRun.checkEventStates(t.Errorf); violations > 0 {
				t.Errorf("workload %d, schedule %s: %d event states left an acknowledged commit missing", seed, commitSchedule.name, violations)
			}
			violations, states := synchronousRun.checkFollowerCuts(t.Errorf, 24)
			if violations > 0 {
				t.Errorf("workload %d, schedule %s: %d follower cuts lost an acknowledged commit", seed, commitSchedule.name, violations)
			}
			eventStates += len(synchronousRun.eventStates)
			followerStates += states
			if commitSchedule.name == "prompt" && synchronousRun.acknowledgedThrough() != len(synchronousRun.commits) {
				t.Errorf("the prompt schedule acknowledged %d of %d commits", synchronousRun.acknowledgedThrough(), len(synchronousRun.commits))
			}
		}
	}
	t.Logf("The test checked %d event states and %d follower disk states.", eventStates, followerStates)
}

// TestSynchronousPowerCutPointsFindLoss requires that each rule that acknowledges too early fails the enumeration.
func TestSynchronousPowerCutPointsFindLoss(t *testing.T) {
	prompt := schedules(1)[0]
	for name, wrong := range map[string]rule{
		"acknowledging at the primary's commit":     acknowledgeAtCommit,
		"reporting a chunk before it is appended":   reportBeforeAppend,
		"reporting a segment copy's temporary file": reportSegmentCopyPosition,
	} {
		violations := 0
		for seed := uint64(1); seed <= 3 && violations == 0; seed++ {
			synchronousRun := newRun(t, 1, 1, wrong, prompt, func(memory *memoryFileSystem) fileSystem { return memory })
			synchronousRun.work(workload(seed))
			violations += synchronousRun.checkEventStates(t.Logf)
			found, _ := synchronousRun.checkFollowerCuts(t.Logf, 24)
			violations += found
		}
		if violations == 0 {
			t.Errorf("the enumeration passed a run that acknowledges by %s", name)
		}
	}
	// A follower whose sync does nothing loses the commits that it reported.
	violations := 0
	for seed := uint64(1); seed <= 3 && violations == 0; seed++ {
		synchronousRun := newRun(t, 1, 1, reportAfterAppend, prompt, func(memory *memoryFileSystem) fileSystem { return unsynced{memory} })
		synchronousRun.work(workload(seed))
		violations, _ = synchronousRun.checkFollowerCuts(t.Logf, 24)
	}
	if violations == 0 {
		t.Error("the enumeration passed a follower whose sync does nothing")
	}
}

func TestSynchronousWithTwoRequiredFollowers(t *testing.T) {
	for _, commitSchedule := range schedules(3) {
		synchronousRun := newRun(t, 2, 2, reportAfterAppend, commitSchedule, func(memory *memoryFileSystem) fileSystem { return memory })
		synchronousRun.work(workload(3))
		if violations := synchronousRun.checkEventStates(t.Errorf); violations > 0 {
			t.Errorf("schedule %s: %d event states left an acknowledged commit missing from a follower", commitSchedule.name, violations)
		}
		if violations, _ := synchronousRun.checkFollowerCuts(t.Errorf, 16); violations > 0 {
			t.Errorf("schedule %s: %d follower cuts lost an acknowledged commit", commitSchedule.name, violations)
		}
	}
}

// promotedHolds requires that the follower with the highest sequence number in a subset holds each acknowledged commit.
func promotedHolds(synchronousRun *run, state eventState, subset []int) error {
	best, bestSequence := -1, uint64(0)
	for _, j := range subset {
		opened, err := openGuarded(newMemoryFileSystem(state.followers[j]), "d")
		if err != nil {
			return err
		}
		if best < 0 || opened.sequence > bestSequence {
			best, bestSequence = j, opened.sequence
		}
	}
	_, err := recovered(state.followers[best], synchronousRun.allowedWhenAcknowledged(state.acknowledgedThrough))
	return err
}

// TestTheSelectionRulePromotesAFollowerThatHoldsEveryAcknowledgedWrite checks, at every event state, the follower with
// the highest sequence among each set of F - N + 1 followers. Promoting one fixed follower of two with N equal to 1
// loses an acknowledged commit under some schedule.
func TestTheSelectionRulePromotesAFollowerThatHoldsEveryAcknowledgedWrite(t *testing.T) {
	for _, followerCounts := range [][2]int{{2, 1}, {3, 2}, {3, 1}} {
		followers, required := followerCounts[0], followerCounts[1]
		for _, commitSchedule := range schedules(5) {
			synchronousRun := newRun(t, followers, required, reportAfterAppend, commitSchedule, func(memory *memoryFileSystem) fileSystem { return memory })
			synchronousRun.work(workload(5))
			for i, state := range synchronousRun.eventStates {
				for mask := 1; mask < 1<<followers; mask++ {
					if bits.OnesCount(uint(mask)) != followers-required+1 {
						continue
					}
					var subset []int
					for j := range followers {
						if mask&(1<<j) != 0 {
							subset = append(subset, j)
						}
					}
					if err := promotedHolds(synchronousRun, state, subset); err != nil {
						t.Fatalf("F=%d N=%d schedule %s, event state %d, followers %v: %v", followers, required, commitSchedule.name, i, subset, err)
					}
				}
			}
		}
	}
}

func TestPromotingOneFixedFollowerOfTwoLosesAcknowledgedWrites(t *testing.T) {
	lost := 0
	for _, commitSchedule := range schedules(5) {
		synchronousRun := newRun(t, 2, 1, reportAfterAppend, commitSchedule, func(memory *memoryFileSystem) fileSystem { return memory })
		synchronousRun.work(workload(5))
		for _, state := range synchronousRun.eventStates {
			for _, only := range [][]int{{0}, {1}} {
				if promotedHolds(synchronousRun, state, only) != nil {
					lost++
				}
			}
		}
	}
	if lost == 0 {
		t.Fatal("promoting a single follower of two with N equal to 1 kept every acknowledged write, so the schedules cannot show why the selection rule takes F - N + 1 followers")
	}
	t.Logf("%d event states lost an acknowledged write when one follower of two was promoted alone.", lost)
}

// TestASegmentCopyAcknowledgesNothingBeforeItFinishes requires that, while a follower receives a segment copy, its
// reports stay at the sequence number of its stored log.
func TestASegmentCopyAcknowledgesNothingBeforeItFinishes(t *testing.T) {
	synchronousRun := newRun(t, 1, 1, reportAfterAppend, schedules(1)[0], func(memory *memoryFileSystem) fileSystem { return memory })
	follower := synchronousRun.followers[0]
	for i := range 30 {
		synchronousRun.advance([]step{{name: "commit", changes: []change{{key: fmt.Sprint("k", i%5), value: make([]byte, 100)}}}})
	}
	synchronousRun.drain()
	synchronousRun.advance([]step{{name: "compact"}, {name: "commit", changes: []change{{key: "after", value: []byte("x")}}}})
	// The primary's new commit sits above the segment copy, so the commit cannot be acknowledged until Finish ran.
	if synchronousRun.commits[len(synchronousRun.commits)-1].acknowledged && follower.store.segment == 0 {
		t.Fatal("a commit was acknowledged while the follower still held the old segment")
	}
	for round := 0; round < 200 && follower.store.segment == 0; round++ {
		synchronousRun.stepFollower(follower)
		synchronousRun.advanceClock()
		if last := synchronousRun.commits[len(synchronousRun.commits)-1]; last.acknowledged && follower.store.segment == 0 {
			t.Fatalf("the last commit was acknowledged at round %d while the follower held the old segment", round)
		}
	}
	if follower.store.segment == 0 {
		t.Fatal("the follower never finished the segment copy")
	}
}
