package store

import (
	"fmt"
	"maps"
	"math/bits"
	"math/rand/v2"
	"slices"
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
		{"slow replica", func(n int) delivery {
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

// A rule is the point at which a replica reports a sequence number, which decides what an acknowledgment proves.
type rule int

const (
	// reportAfterAppend reports the sequence number of the replica's stored log once AppendLog returned.
	reportAfterAppend rule = iota
	// reportBeforeAppend reports the sequence number of a chunk before AppendLog writes it.
	reportBeforeAppend
	// reportCopiedCheckpoint reports the sequence number of a checkpoint before its copy finished.
	reportCopiedCheckpoint
	// acknowledgeAtCommit acknowledges each commit as the primary's commit returns.
	acknowledgeAtCommit
)

// A simulatedReplica is a replica store on a disk of its own, with the copy of a checkpoint that it receives.
type simulatedReplica struct {
	memory         *memoryFileSystem
	store          *Store
	identity       ReplicaIdentity
	retention      *Retention
	checkpointCopy *CheckpointCopy
}

// A replicatedCommit is a commit that changed the primary's store. It holds the commit's sequence number, the model
// after it, and each replica's operation count when the replicas acknowledged it.
type replicatedCommit struct {
	through              uint64
	after                map[string]string
	acknowledged         bool
	acknowledgedReplicas []int
}

// An eventState is the state of a run between two events: each replica's files and how many commits were acknowledged.
type eventState struct {
	replicas            []map[string][]byte
	acknowledgedThrough int
}

// A run is a workload on a primary and its replicas under a schedule.
type run struct {
	t           *testing.T
	required    int
	rule        rule
	schedule    schedule
	primaryMem  *memoryFileSystem
	primary     *Store
	replicas    []*simulatedReplica
	acks        *Acknowledgments
	commits     []replicatedCommit
	eventStates []eventState
	delayed     []func()
	events      int
	chunks      int
	reports     int
	model       map[string]string
	connections uint64
}

func newRun(t *testing.T, replicas, required int, commitRule rule, commitSchedule schedule, wrap func(*memoryFileSystem) fileSystem) *run {
	primaryMem := newMemoryFileSystem(nil)
	primary, err := openOn(primaryMem, "d", Options{CacheBytes: 1 << 20, CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	synchronousRun := &run{t: t, required: required, rule: commitRule, schedule: commitSchedule, primaryMem: primaryMem, primary: primary, model: map[string]string{}, connections: 1}
	synchronousRun.acks = NewAcknowledgments(required, time.Hour, newClock().now)
	for i := range replicas {
		memory := newMemoryFileSystem(nil)
		files := wrap(memory)
		opened, err := openOn(files, "d")
		if err != nil {
			t.Fatal(err)
		}
		synchronousRun.replicas = append(synchronousRun.replicas, &simulatedReplica{memory: memory, store: opened, identity: ReplicaIdentity{byte(i + 1)}})
	}
	synchronousRun.record()
	return synchronousRun
}

func (synchronousRun *run) record() {
	state := eventState{acknowledgedThrough: synchronousRun.acknowledgedThrough()}
	for _, replica := range synchronousRun.replicas {
		state.replicas = append(state.replicas, replica.memory.volatile())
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

func (synchronousRun *run) markAcknowledged(commit *replicatedCommit) {
	commit.acknowledged = true
	for _, replica := range synchronousRun.replicas {
		commit.acknowledgedReplicas = append(commit.acknowledgedReplicas, replica.memory.operationCount())
	}
}

func (synchronousRun *run) deliverReport(replica *simulatedReplica, sequence uint64) {
	committed, _ := synchronousRun.primaryCommitted()
	synchronousRun.acks.Report(replica.identity, synchronousRun.connections, sequence, committed)
	synchronousRun.acknowledge()
}

func (synchronousRun *run) primaryCommitted() (uint64, bool) {
	position, err := synchronousRun.primary.LogPosition()
	return position.Sequence, err == nil
}

func (synchronousRun *run) sendReport(replica *simulatedReplica, sequence uint64) {
	n := synchronousRun.reports
	synchronousRun.reports++
	switch synchronousRun.schedule.report(n) {
	case arrives:
		synchronousRun.deliverReport(replica, sequence)
	case isLost:
	case isDelayed:
		synchronousRun.delayed = append(synchronousRun.delayed, func() { synchronousRun.deliverReport(replica, sequence) })
	case arrivesTwice:
		synchronousRun.deliverReport(replica, sequence)
		synchronousRun.delayed = append(synchronousRun.delayed, func() { synchronousRun.deliverReport(replica, sequence) })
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

// stepReplica lets a replica take one chunk of the primary's log, or one chunk of a checkpoint.
func (synchronousRun *run) stepReplica(replica *simulatedReplica) {
	n := synchronousRun.chunks
	synchronousRun.chunks++
	if synchronousRun.schedule.chunk(n) == isLost {
		return
	}
	if replica.checkpointCopy != nil {
		part, err := replica.retention.ReadCheckpoint(replica.checkpointCopy.Size(), 400)
		if err != nil {
			synchronousRun.t.Fatal(err)
		}
		if err := replica.checkpointCopy.Append(part.Data); err != nil {
			synchronousRun.t.Fatal(err)
		}
		if synchronousRun.rule == reportCopiedCheckpoint {
			synchronousRun.sendReport(replica, part.Sequence)
		}
		if replica.checkpointCopy.Size() >= part.Size {
			if err := replica.checkpointCopy.Finish(); err != nil {
				synchronousRun.t.Fatal(err)
			}
			replica.retention.Release()
			replica.checkpointCopy = nil
			synchronousRun.reportStored(replica)
		}
		return
	}
	position, err := replica.store.LogPosition()
	if err != nil {
		synchronousRun.t.Fatal(err)
	}
	read, err := synchronousRun.primary.ReadLog(position.Segment, position.Size, position.Tail, 200)
	if err != nil {
		synchronousRun.t.Fatal(err)
	}
	switch read.State {
	case LogDiverged:
		synchronousRun.t.Fatal("a replica's log diverged from the primary's")
	case LogTrimmed:
		var err error
		if replica.checkpointCopy, err = replica.store.BeginCheckpointCopy(); err != nil {
			synchronousRun.t.Fatal(err)
		}
		replica.retention = synchronousRun.primary.Retain()
		return
	}
	if read.AtEnd(position.Segment) {
		return
	}
	if synchronousRun.rule == reportBeforeAppend {
		synchronousRun.sendReport(replica, read.Sequence)
	}
	if err := replica.store.AppendLog(read.Segment, read.Data); err != nil {
		synchronousRun.t.Fatal(err)
	}
	synchronousRun.reportStored(replica)
}

// reportStored reports the sequence number of the replica's stored log, which a rule that reports elsewhere skips.
func (synchronousRun *run) reportStored(replica *simulatedReplica) {
	if synchronousRun.rule != reportAfterAppend {
		return
	}
	position, err := replica.store.LogPosition()
	if err != nil {
		synchronousRun.t.Fatal(err)
	}
	synchronousRun.sendReport(replica, position.Sequence)
}

func (synchronousRun *run) work(steps []step) {
	synchronousRun.advance(steps)
	synchronousRun.drain()
}

func (synchronousRun *run) advance(steps []step) {
	for _, workloadStep := range steps {
		var err error
		if workloadStep.name == "reopen" {
			// A restart empties the primary's acknowledgments, and the replicas report again.
			synchronousRun.acks = NewAcknowledgments(synchronousRun.required, time.Hour, newClock().now)
			synchronousRun.connections++
			// A restart also ends each replica's connection, and a copy of a checkpoint with it.
			for _, replica := range synchronousRun.replicas {
				if replica.checkpointCopy != nil {
					replica.checkpointCopy.Abort()
					replica.checkpointCopy = nil
				}
			}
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
				synchronousRun.commits = append(synchronousRun.commits, replicatedCommit{through: sequence, after: maps.Clone(synchronousRun.model)})
				if synchronousRun.rule == acknowledgeAtCommit {
					synchronousRun.markAcknowledged(&synchronousRun.commits[len(synchronousRun.commits)-1])
				}
			}
		}
		synchronousRun.advanceClock()
		for _, replica := range synchronousRun.replicas {
			for range 3 {
				synchronousRun.stepReplica(replica)
				synchronousRun.advanceClock()
			}
		}
	}
}

func (synchronousRun *run) drain() {
	for round := 0; round < 400 && (len(synchronousRun.delayed) > 0 || round < 40); round++ {
		for _, replica := range synchronousRun.replicas {
			synchronousRun.stepReplica(replica)
		}
		synchronousRun.advanceClock()
	}
}

// allowedWhenAcknowledged returns the contents that a replica may hold when it must hold the commit at position.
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

// checkEventStates requires that after each event state the replica with the most of the log, which a failover promotes,
// holds every acknowledged commit. It returns the number of violations.
func (synchronousRun *run) checkEventStates(report func(string, ...any)) (violations int) {
	for i, state := range synchronousRun.eventStates {
		for j, files := range state.replicas {
			if synchronousRun.required != len(synchronousRun.replicas) && j > 0 {
				continue
			}
			if _, err := recovered(files, synchronousRun.allowedWhenAcknowledged(state.acknowledgedThrough)); err != nil {
				if violations++; violations <= 4 {
					report("event state %d of %d, replica %d, %d commits acknowledged: %v", i, len(synchronousRun.eventStates), j, state.acknowledgedThrough, err)
				}
			}
		}
	}
	return violations
}

// checkReplicaCuts cuts the power of each replica after every prefix of its operations and requires that the
// replica alone holds each commit that was acknowledged by then. It applies when every replica is required.
func (synchronousRun *run) checkReplicaCuts(report func(string, ...any), limit int) (violations, states int) {
	for j, replica := range synchronousRun.replicas {
		base := newPowerCutBase(nil)
		for n := 0; n <= len(replica.memory.operations); n++ {
			if n > 0 {
				base.advance(replica.memory.operations[n-1])
			}
			acknowledgedThrough := 0
			for i, commit := range synchronousRun.commits {
				if commit.acknowledged && commit.acknowledgedReplicas[j] <= n {
					acknowledgedThrough = i + 1
				}
			}
			base.states(rand.New(rand.NewPCG(uint64(j), uint64(n))), limit, func(files map[string][]byte, description string) {
				states++
				if _, err := recovered(files, synchronousRun.allowedWhenAcknowledged(acknowledgedThrough)); err != nil {
					if violations++; violations <= 4 {
						report("replica %d cut after operation %d of %d, %d commits acknowledged, state [%s]: %v", j, n, len(replica.memory.operations), acknowledgedThrough, description, err)
					}
				}
			})
		}
	}
	return violations, states
}

func TestSynchronousPowerCutPoints(t *testing.T) {
	var eventStates, replicaStates int
	for seed := uint64(1); seed <= 2; seed++ {
		for _, commitSchedule := range schedules(seed) {
			synchronousRun := newRun(t, 1, 1, reportAfterAppend, commitSchedule, func(memory *memoryFileSystem) fileSystem { return memory })
			synchronousRun.work(workload(seed))
			if violations := synchronousRun.checkEventStates(t.Errorf); violations > 0 {
				t.Errorf("workload %d, schedule %s: %d event states left an acknowledged commit missing", seed, commitSchedule.name, violations)
			}
			violations, states := synchronousRun.checkReplicaCuts(t.Errorf, 24)
			if violations > 0 {
				t.Errorf("workload %d, schedule %s: %d replica cuts lost an acknowledged commit", seed, commitSchedule.name, violations)
			}
			eventStates += len(synchronousRun.eventStates)
			replicaStates += states
			if commitSchedule.name == "prompt" && synchronousRun.acknowledgedThrough() != len(synchronousRun.commits) {
				t.Errorf("the prompt schedule acknowledged %d of %d commits", synchronousRun.acknowledgedThrough(), len(synchronousRun.commits))
			}
		}
	}
	t.Logf("The test checked %d event states and %d replica disk states.", eventStates, replicaStates)
}

// TestSynchronousPowerCutPointsFindLoss requires that each rule that acknowledges too early fails the enumeration.
func TestSynchronousPowerCutPointsFindLoss(t *testing.T) {
	planned := schedules(1)
	prompt := planned[0]
	for name, wrong := range map[string]rule{
		"acknowledging at the primary's commit":       acknowledgeAtCommit,
		"reporting a chunk before it is appended":     reportBeforeAppend,
		"reporting a checkpoint that is being copied": reportCopiedCheckpoint,
	} {
		violations := 0
		for seed := uint64(1); seed <= 3 && violations == 0; seed++ {
			followed := prompt
			if wrong == reportCopiedCheckpoint {
				// A replica copies a checkpoint only after it falls behind, which the partition makes it do.
				followed = planned[slices.IndexFunc(planned, func(found schedule) bool { return found.name == "partition" })]
			}
			synchronousRun := newRun(t, 1, 1, wrong, followed, func(memory *memoryFileSystem) fileSystem { return memory })
			synchronousRun.work(workload(seed))
			violations += synchronousRun.checkEventStates(t.Logf)
			found, _ := synchronousRun.checkReplicaCuts(t.Logf, 24)
			violations += found
		}
		if violations == 0 {
			t.Errorf("the enumeration passed a run that acknowledges by %s", name)
		}
	}
	// A replica whose sync does nothing loses the commits that it reported.
	violations := 0
	for seed := uint64(1); seed <= 3 && violations == 0; seed++ {
		synchronousRun := newRun(t, 1, 1, reportAfterAppend, prompt, func(memory *memoryFileSystem) fileSystem { return unsynced{memory} })
		synchronousRun.work(workload(seed))
		violations, _ = synchronousRun.checkReplicaCuts(t.Logf, 24)
	}
	if violations == 0 {
		t.Error("the enumeration passed a replica whose sync does nothing")
	}
}

func TestSynchronousWithTwoRequiredReplicas(t *testing.T) {
	for _, commitSchedule := range schedules(3) {
		synchronousRun := newRun(t, 2, 2, reportAfterAppend, commitSchedule, func(memory *memoryFileSystem) fileSystem { return memory })
		synchronousRun.work(workload(3))
		if violations := synchronousRun.checkEventStates(t.Errorf); violations > 0 {
			t.Errorf("schedule %s: %d event states left an acknowledged commit missing from a replica", commitSchedule.name, violations)
		}
		if violations, _ := synchronousRun.checkReplicaCuts(t.Errorf, 16); violations > 0 {
			t.Errorf("schedule %s: %d replica cuts lost an acknowledged commit", commitSchedule.name, violations)
		}
	}
}

// promotedHolds requires that the replica with the highest sequence number in a subset holds each acknowledged commit.
func promotedHolds(synchronousRun *run, state eventState, subset []int) error {
	best, bestSequence := -1, uint64(0)
	for _, j := range subset {
		opened, err := openGuarded(newMemoryFileSystem(state.replicas[j]), "d")
		if err != nil {
			return err
		}
		if best < 0 || opened.sequence > bestSequence {
			best, bestSequence = j, opened.sequence
		}
	}
	_, err := recovered(state.replicas[best], synchronousRun.allowedWhenAcknowledged(state.acknowledgedThrough))
	return err
}

// TestTheSelectionRulePromotesAReplicaThatHoldsEveryAcknowledgedWrite checks, at every event state, the replica with
// the highest sequence among each set of F - N + 1 replicas. Promoting one fixed replica of two with N equal to 1
// loses an acknowledged commit under some schedule.
func TestTheSelectionRulePromotesAReplicaThatHoldsEveryAcknowledgedWrite(t *testing.T) {
	for _, replicaCounts := range [][2]int{{2, 1}, {3, 2}, {3, 1}} {
		replicas, required := replicaCounts[0], replicaCounts[1]
		for _, commitSchedule := range schedules(5) {
			synchronousRun := newRun(t, replicas, required, reportAfterAppend, commitSchedule, func(memory *memoryFileSystem) fileSystem { return memory })
			synchronousRun.work(workload(5))
			for i, state := range synchronousRun.eventStates {
				for mask := 1; mask < 1<<replicas; mask++ {
					if bits.OnesCount(uint(mask)) != replicas-required+1 {
						continue
					}
					var subset []int
					for j := range replicas {
						if mask&(1<<j) != 0 {
							subset = append(subset, j)
						}
					}
					if err := promotedHolds(synchronousRun, state, subset); err != nil {
						t.Fatalf("F=%d N=%d schedule %s, event state %d, replicas %v: %v", replicas, required, commitSchedule.name, i, subset, err)
					}
				}
			}
		}
	}
}

func TestPromotingOneFixedReplicaOfTwoLosesAcknowledgedWrites(t *testing.T) {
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
		t.Fatal("promoting a single replica of two with N equal to 1 kept every acknowledged write, so the schedules cannot show why the selection rule takes F - N + 1 replicas")
	}
	t.Logf("%d event states lost an acknowledged write when one replica of two was promoted alone.", lost)
}

// TestACheckpointCopyAcknowledgesNothingBeforeItFinishes requires that, while a replica receives a copy of a
// checkpoint, its reports stay at the sequence number of its stored log.
func TestACheckpointCopyAcknowledgesNothingBeforeItFinishes(t *testing.T) {
	synchronousRun := newRun(t, 1, 1, reportAfterAppend, schedules(1)[0], func(memory *memoryFileSystem) fileSystem { return memory })
	synchronousRun.primary.options.LogRetainBytes = 0
	replica := synchronousRun.replicas[0]
	// The replica takes no chunk while the primary commits and trims the log that the replica needs.
	for i := range 30 {
		commitStep(synchronousRun.primary, step{changes: []change{{key: fmt.Sprint("k", i%5), value: make([]byte, 100)}}})
	}
	if err := synchronousRun.primary.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	synchronousRun.advance([]step{{name: "commit", changes: []change{{key: "after", value: []byte("x")}}}})
	for round := 0; round < 200 && replica.store.segment == 0; round++ {
		synchronousRun.stepReplica(replica)
		synchronousRun.advanceClock()
		if synchronousRun.commits[len(synchronousRun.commits)-1].acknowledged && replica.store.segment == 0 {
			t.Fatalf("the last commit was acknowledged at round %d while the replica held the old log", round)
		}
	}
	if replica.store.segment == 0 {
		t.Fatal("the replica never finished the copy of the checkpoint")
	}
}
