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

func newRun(t *testing.T, followers, required int, r rule, s schedule, wrap func(*memoryFileSystem) fileSystem) *run {
	primaryMem := newMemoryFileSystem(nil)
	primary, err := openOn(primaryMem, "d")
	if err != nil {
		t.Fatal(err)
	}
	x := &run{t: t, required: required, rule: r, schedule: s, primaryMem: primaryMem, primary: primary, model: map[string]string{}, connections: 1}
	x.acks = NewAcknowledgments(required, time.Hour, newClock().now)
	for i := range followers {
		memory := newMemoryFileSystem(nil)
		files := wrap(memory)
		opened, err := openOn(files, "d")
		if err != nil {
			t.Fatal(err)
		}
		x.followers = append(x.followers, &simulatedFollower{memory: memory, store: opened, identity: FollowerIdentity{byte(i + 1)}})
	}
	x.record()
	return x
}

func (x *run) record() {
	m := eventState{acknowledgedThrough: x.acknowledgedThrough()}
	for _, f := range x.followers {
		m.followers = append(m.followers, f.memory.volatile())
	}
	x.eventStates = append(x.eventStates, m)
}

func (x *run) acknowledgedThrough() (count int) {
	for i, c := range x.commits {
		if c.acknowledged {
			count = i + 1
		}
	}
	return count
}

func (x *run) acknowledge() {
	for i := range x.commits {
		c := &x.commits[i]
		if c.acknowledged || !x.acks.Confirmed(c.through) {
			continue
		}
		x.markAcknowledged(c)
	}
}

func (x *run) markAcknowledged(c *followedCommit) {
	c.acknowledged = true
	for _, f := range x.followers {
		c.acknowledgedFollowers = append(c.acknowledgedFollowers, f.memory.operationCount())
	}
}

func (x *run) deliverReport(f *simulatedFollower, sequence uint64) {
	committed, _ := x.primaryCommitted()
	x.acks.Report(f.identity, x.connections, sequence, committed)
	x.acknowledge()
}

func (x *run) primaryCommitted() (uint64, bool) {
	position, err := x.primary.LogPosition()
	return position.Sequence, err == nil
}

func (x *run) sendReport(f *simulatedFollower, sequence uint64) {
	n := x.reports
	x.reports++
	switch x.schedule.report(n) {
	case arrives:
		x.deliverReport(f, sequence)
	case isLost:
	case isDelayed:
		x.delayed = append(x.delayed, func() { x.deliverReport(f, sequence) })
	case arrivesTwice:
		x.deliverReport(f, sequence)
		x.delayed = append(x.delayed, func() { x.deliverReport(f, sequence) })
	}
}

func (x *run) advanceClock() {
	x.events++
	if len(x.delayed) > 0 && x.events%2 == 0 {
		deliver := x.delayed[0]
		x.delayed = x.delayed[1:]
		deliver()
	}
	x.record()
}

// stepFollower lets a follower take one chunk of the primary's log, or one chunk of a segment copy.
func (x *run) stepFollower(f *simulatedFollower) {
	n := x.chunks
	x.chunks++
	if x.schedule.chunk(n) == isLost {
		return
	}
	if f.segmentCopy != nil {
		segmentCopy := f.segmentCopy
		_, size, tail := segmentCopy.Position()
		part, err := x.primary.ReadLog(segmentCopy.segment, size, tail, 200)
		if err != nil {
			x.t.Fatal(err)
		}
		if part.State != LogData || len(part.Data) == 0 {
			segmentCopy.Abort()
			f.segmentCopy = nil
			return
		}
		if err := segmentCopy.Append(part.Data); err != nil {
			x.t.Fatal(err)
		}
		if x.rule == reportSegmentCopyPosition {
			x.sendReport(f, segmentCopy.sequence)
		}
		if segmentCopy.Complete() {
			if err := segmentCopy.Finish(); err != nil {
				x.t.Fatal(err)
			}
			f.segmentCopy = nil
			x.reportStored(f)
		}
		return
	}
	position, err := f.store.LogPosition()
	if err != nil {
		x.t.Fatal(err)
	}
	read, err := x.primary.ReadLog(position.Segment, position.Size, position.Tail, 200)
	if err != nil {
		x.t.Fatal(err)
	}
	switch read.State {
	case LogDiverged:
		x.t.Fatal("a follower's log diverged from the primary's")
	case LogSegmentGone:
		var err error
		if f.segmentCopy, err = f.store.BeginSegmentCopy(read.Segment); err != nil {
			x.t.Fatal(err)
		}
		return
	}
	if len(read.Data) == 0 {
		return
	}
	if x.rule == reportBeforeAppend {
		x.sendReport(f, read.Sequence)
	}
	if err := f.store.AppendLog(read.Data); err != nil {
		x.t.Fatal(err)
	}
	x.reportStored(f)
	return
}

// reportStored reports the sequence number of the follower's stored log, which a rule that reports elsewhere skips.
func (x *run) reportStored(f *simulatedFollower) {
	if x.rule != reportAfterAppend {
		return
	}
	position, err := f.store.LogPosition()
	if err != nil {
		x.t.Fatal(err)
	}
	x.sendReport(f, position.Sequence)
}

func (x *run) work(steps []step) {
	x.advance(steps)
	x.drain()
}

func (x *run) advance(steps []step) {
	for _, workloadStep := range steps {
		var err error
		if workloadStep.name == "reopen" {
			// A restart empties the primary's acknowledgments, and the followers report again.
			x.acks = NewAcknowledgments(x.required, time.Hour, newClock().now)
			x.connections++
		}
		x.primary, err = runStep(x.primary, x.primaryMem, workloadStep)
		if err == errCondition {
			err = nil
		}
		if err != nil {
			x.t.Fatal(err)
		}
		if workloadStep.name == "commit" && applyStep(x.model, workloadStep) {
			if sequence, _ := x.primaryCommitted(); len(x.commits) == 0 || x.commits[len(x.commits)-1].through != sequence {
				x.commits = append(x.commits, followedCommit{through: sequence, after: maps.Clone(x.model)})
				if x.rule == acknowledgeAtCommit {
					x.markAcknowledged(&x.commits[len(x.commits)-1])
				}
			}
		}
		x.advanceClock()
		for _, f := range x.followers {
			for range 3 {
				x.stepFollower(f)
				x.advanceClock()
			}
		}
	}
}

func (x *run) drain() {
	for round := 0; round < 400 && (len(x.delayed) > 0 || round < 40); round++ {
		for _, f := range x.followers {
			x.stepFollower(f)
		}
		x.advanceClock()
	}
}

// allowedWhenAcknowledged returns the contents that a follower may hold when it must hold commit k.
func (x *run) allowedWhenAcknowledged(k int) []map[string]string {
	var allowed []map[string]string
	if k == 0 {
		allowed = append(allowed, map[string]string{})
	}
	for i := max(k, 1); i <= len(x.commits); i++ {
		allowed = append(allowed, x.commits[i-1].after)
	}
	return allowed
}

// checkEventStates requires that after each event state the follower with the most of the log, which a failover promotes,
// holds every acknowledged commit. It returns the number of violations.
func (x *run) checkEventStates(report func(string, ...any)) (violations int) {
	for i, m := range x.eventStates {
		for j, files := range m.followers {
			if x.required != len(x.followers) && j > 0 {
				continue
			}
			if _, err := recovered(files, x.allowedWhenAcknowledged(m.acknowledgedThrough)); err != nil {
				if violations++; violations <= 4 {
					report("event state %d of %d, follower %d, %d commits acknowledged: %v", i, len(x.eventStates), j, m.acknowledgedThrough, err)
				}
			}
		}
	}
	return violations
}

// checkFollowerCuts cuts the power of each follower after every prefix of its operations and requires that the
// follower alone holds each commit that was acknowledged by then. It applies when every follower is required.
func (x *run) checkFollowerCuts(report func(string, ...any), limit int) (violations, states int) {
	for j, f := range x.followers {
		base := newPowerCutBase(nil)
		for n := 0; n <= len(f.memory.operations); n++ {
			if n > 0 {
				base.advance(f.memory.operations[n-1])
			}
			acknowledgedThrough := 0
			for i, c := range x.commits {
				if c.acknowledged && c.acknowledgedFollowers[j] <= n {
					acknowledgedThrough = i + 1
				}
			}
			base.states(rand.New(rand.NewPCG(uint64(j), uint64(n))), limit, func(files map[string][]byte, description string) {
				states++
				if _, err := recovered(files, x.allowedWhenAcknowledged(acknowledgedThrough)); err != nil {
					if violations++; violations <= 4 {
						report("follower %d cut after operation %d of %d, %d commits acknowledged, state [%s]: %v", j, n, len(f.memory.operations), acknowledgedThrough, description, err)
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
		for _, s := range schedules(seed) {
			x := newRun(t, 1, 1, reportAfterAppend, s, func(m *memoryFileSystem) fileSystem { return m })
			x.work(workload(seed))
			if violations := x.checkEventStates(t.Errorf); violations > 0 {
				t.Errorf("workload %d, schedule %s: %d event states left an acknowledged commit missing", seed, s.name, violations)
			}
			violations, states := x.checkFollowerCuts(t.Errorf, 24)
			if violations > 0 {
				t.Errorf("workload %d, schedule %s: %d follower cuts lost an acknowledged commit", seed, s.name, violations)
			}
			eventStates += len(x.eventStates)
			followerStates += states
			if s.name == "prompt" && x.acknowledgedThrough() != len(x.commits) {
				t.Errorf("the prompt schedule acknowledged %d of %d commits", x.acknowledgedThrough(), len(x.commits))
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
			x := newRun(t, 1, 1, wrong, prompt, func(m *memoryFileSystem) fileSystem { return m })
			x.work(workload(seed))
			violations += x.checkEventStates(t.Logf)
			found, _ := x.checkFollowerCuts(t.Logf, 24)
			violations += found
		}
		if violations == 0 {
			t.Errorf("the enumeration passed a run that acknowledges by %s", name)
		}
	}
	// A follower whose sync does nothing loses the commits that it reported.
	violations := 0
	for seed := uint64(1); seed <= 3 && violations == 0; seed++ {
		x := newRun(t, 1, 1, reportAfterAppend, prompt, func(m *memoryFileSystem) fileSystem { return unsynced{m} })
		x.work(workload(seed))
		violations, _ = x.checkFollowerCuts(t.Logf, 24)
	}
	if violations == 0 {
		t.Error("the enumeration passed a follower whose sync does nothing")
	}
}

func TestSynchronousWithTwoRequiredFollowers(t *testing.T) {
	for _, s := range schedules(3) {
		x := newRun(t, 2, 2, reportAfterAppend, s, func(m *memoryFileSystem) fileSystem { return m })
		x.work(workload(3))
		if violations := x.checkEventStates(t.Errorf); violations > 0 {
			t.Errorf("schedule %s: %d event states left an acknowledged commit missing from a follower", s.name, violations)
		}
		if violations, _ := x.checkFollowerCuts(t.Errorf, 16); violations > 0 {
			t.Errorf("schedule %s: %d follower cuts lost an acknowledged commit", s.name, violations)
		}
	}
}

// promotedHolds requires that the follower with the highest sequence number in a subset holds each acknowledged commit.
func promotedHolds(x *run, m eventState, subset []int) error {
	best, bestSequence := -1, uint64(0)
	for _, j := range subset {
		opened, err := openGuarded(newMemoryFileSystem(m.followers[j]), "d")
		if err != nil {
			return err
		}
		if best < 0 || opened.sequence > bestSequence {
			best, bestSequence = j, opened.sequence
		}
	}
	_, err := recovered(m.followers[best], x.allowedWhenAcknowledged(m.acknowledgedThrough))
	return err
}

// TestTheSelectionRulePromotesAFollowerThatHoldsEveryAcknowledgedWrite checks, at every event state, the follower with
// the highest sequence among each set of F - N + 1 followers. Promoting one fixed follower of two with N equal to 1
// loses an acknowledged commit under some schedule.
func TestTheSelectionRulePromotesAFollowerThatHoldsEveryAcknowledgedWrite(t *testing.T) {
	for _, followerCounts := range [][2]int{{2, 1}, {3, 2}, {3, 1}} {
		followers, required := followerCounts[0], followerCounts[1]
		for _, s := range schedules(5) {
			x := newRun(t, followers, required, reportAfterAppend, s, func(m *memoryFileSystem) fileSystem { return m })
			x.work(workload(5))
			for i, m := range x.eventStates {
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
					if err := promotedHolds(x, m, subset); err != nil {
						t.Fatalf("F=%d N=%d schedule %s, event state %d, followers %v: %v", followers, required, s.name, i, subset, err)
					}
				}
			}
		}
	}
}

func TestPromotingOneFixedFollowerOfTwoLosesAcknowledgedWrites(t *testing.T) {
	lost := 0
	for _, s := range schedules(5) {
		x := newRun(t, 2, 1, reportAfterAppend, s, func(m *memoryFileSystem) fileSystem { return m })
		x.work(workload(5))
		for _, m := range x.eventStates {
			for _, only := range [][]int{{0}, {1}} {
				if promotedHolds(x, m, only) != nil {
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
	x := newRun(t, 1, 1, reportAfterAppend, schedules(1)[0], func(m *memoryFileSystem) fileSystem { return m })
	f := x.followers[0]
	for i := range 30 {
		x.advance([]step{{name: "commit", changes: []change{{key: fmt.Sprint("k", i%5), value: make([]byte, 100)}}}})
	}
	x.drain()
	x.advance([]step{{name: "compact"}, {name: "commit", changes: []change{{key: "after", value: []byte("x")}}}})
	// The primary's new commit sits above the segment copy, so the commit cannot be acknowledged until Finish ran.
	if x.commits[len(x.commits)-1].acknowledged && f.store.segment == 0 {
		t.Fatal("a commit was acknowledged while the follower still held the old segment")
	}
	for round := 0; round < 200 && f.store.segment == 0; round++ {
		x.stepFollower(f)
		x.advanceClock()
		if last := x.commits[len(x.commits)-1]; last.acknowledged && f.store.segment == 0 {
			t.Fatalf("the last commit was acknowledged at round %d while the follower held the old segment", round)
		}
	}
	if f.store.segment == 0 {
		t.Fatal("the follower never finished the segment copy")
	}
}
