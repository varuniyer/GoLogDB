package store

import (
	"bufio"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// writerStep is commit number i of the writer process, which a reader can compute again.
func writerStep(i int) step {
	workloadStep := step{name: "commit", changes: []change{
		{key: "seq", value: []byte(strconv.Itoa(i))},
		{key: fmt.Sprintf("k/%03d", i%300), value: []byte(strings.Repeat(fmt.Sprintf("%08d", i), 1+i%40))},
	}}
	if i%3 == 0 {
		workloadStep.changes = append(workloadStep.changes, change{key: fmt.Sprintf("k/%03d", i*7%300), isDelete: true})
	}
	if i%50 == 0 {
		workloadStep.changes = append(workloadStep.changes, change{key: fmt.Sprintf("big/%d", i/50%48), value: []byte(strings.Repeat(fmt.Sprintf("%016d", i), 1280))})
	}
	return workloadStep
}

// writer is the second process of a test that stops a running store. It commits without end, prints
// each commit's number once the store acknowledges it, and requests a compaction every 100 commits.
// It prints a line before and after its open and around each requested compaction.
func writer(directory, backups string) {
	groupBytes, compactionMinimumExtraBytes = 8192, 1<<20
	var files fileSystem = disk{}
	if os.Getenv("GOLOGDB_WRITER_SYNC_DOES_NOTHING") != "" {
		// A store whose sync does nothing is the control, which the power-cut tests must fail.
		files = unsynced{files}
	}
	fmt.Fprintln(os.Stdout, "start")
	store, err := openOn(files, directory)
	if err != nil {
		fmt.Fprintln(os.Stderr, "The writer's open failed:", err)
		os.Exit(3)
	}
	found, err := contents(store)
	if err != nil {
		fmt.Fprintln(os.Stderr, "The writer's read failed:", err)
		os.Exit(3)
	}
	// A small after-bytes setting makes the commit loop write index files, which the power cuts reach.
	if err := store.SetIndexFile(32<<10, 0); err != nil {
		fmt.Fprintln(os.Stderr, "The writer's index settings failed:", err)
		os.Exit(3)
	}
	fmt.Fprintln(os.Stdout, "open")
	last, _ := strconv.Atoi(found["seq"])
	// A synchronous writer prints a commit only once the follower reported a sequence number that holds it.
	var acknowledgments *Acknowledgments
	if os.Getenv("GOLOGDB_SYNCHRONOUS") != "" {
		acknowledgments = NewAcknowledgments(1, time.Hour, time.Now)
	}
	if followerDirectory := os.Getenv("GOLOGDB_FOLLOWER_DIRECTORY"); followerDirectory != "" {
		go follow(store, followerDirectory, acknowledgments)
	}
	// The goroutine backs the store up every 20 to 120 ms and prints each backup that has returned. A backup's
	// sequence number must lie between the last acknowledged commit before it and one past the last after it.
	var acknowledged atomic.Int64
	acknowledged.Store(int64(last))
	// The control that skips the sync of backups leaves the store's own syncs in place.
	var destination fileSystem = disk{}
	if os.Getenv("GOLOGDB_BACKUP_SYNC_DOES_NOTHING") != "" {
		destination = unsynced{destination}
	}
	// A backup directory that a power cut can remove would take its backups along, so each new directory is synced.
	syncDirectories := func(directories ...string) {
		for _, directory := range directories {
			if err := (disk{}).SyncDirectory(directory); err != nil {
				fmt.Fprintln(os.Stderr, "The writer's backup directory failed:", err)
				os.Exit(3)
			}
		}
	}
	if err := os.MkdirAll(backups, 0o700); err != nil {
		fmt.Fprintln(os.Stderr, "The writer's backup directory failed:", err)
		os.Exit(3)
	}
	syncDirectories(backups, filepath.Dir(backups))
	go func() {
		for n := 1; ; n++ {
			time.Sleep(time.Duration(20+rand.IntN(100)) * time.Millisecond)
			to, before := filepath.Join(backups, fmt.Sprintf("%d-%d", os.Getpid(), n)), acknowledged.Load()
			if err := os.Mkdir(to, 0o700); err != nil {
				fmt.Fprintln(os.Stderr, "The writer's backup directory failed:", err)
				os.Exit(3)
			}
			syncDirectories(backups)
			summary, err := backupOn(disk{}, destination, directory, to)
			if after := acknowledged.Load(); err != nil || int64(summary.Sequence) < before || int64(summary.Sequence) > after+1 {
				fmt.Fprintf(os.Stderr, "The writer's backup %d returned %v, %v, and the writer acknowledged commit %d before it and commit %d after it\n", n, summary, err, before, after)
				os.Exit(3)
			}
			fmt.Fprintf(os.Stdout, "backup %s\t%v\n", to, summary)
		}
	}()
	for i := last + 1; ; i++ {
		if err := commitStep(store, writerStep(i)); err != nil {
			fmt.Fprintln(os.Stderr, "The writer's commit failed:", err)
			os.Exit(3)
		}
		// The control acknowledges before the follower's report, which the synchronous test must fail.
		if acknowledgments != nil && os.Getenv("GOLOGDB_ACKNOWLEDGE_BEFORE_FOLLOWER") == "" && !acknowledgments.Wait(uint64(i), time.Minute) {
			fmt.Fprintln(os.Stderr, "The follower reported no sequence number that holds commit", i)
			os.Exit(3)
		}
		acknowledged.Store(int64(i))
		fmt.Fprintln(os.Stdout, i)
		if i%100 == 0 {
			fmt.Fprintln(os.Stdout, "C")
			if err := store.Compact(); err != nil {
				fmt.Fprintln(os.Stderr, "The writer's compaction failed:", err)
				os.Exit(3)
			}
			fmt.Fprintln(os.Stdout, "c")
		}
	}
}

// follow pulls the writer's store into a follower in a directory that a power cut reaches, and prints the
// sequence number of the follower after each pull that changed it, which is a commit that the follower synced.
// With acknowledgments, it reports that number after each pull.
func follow(writer *Store, directory string, acknowledgments *Acknowledgments) {
	var files fileSystem = disk{}
	if os.Getenv("GOLOGDB_FOLLOWER_SYNC_DOES_NOTHING") != "" {
		// A follower whose sync does nothing is the control, which the follower's power-cut test must fail.
		files = unsynced{files}
	}
	follower, err := openOn(files, directory)
	if err != nil {
		fmt.Fprintln(os.Stderr, "The follower's open failed:", err)
		os.Exit(3)
	}
	if err := follower.SetIndexFile(32<<10, 0); err != nil {
		fmt.Fprintln(os.Stderr, "The follower's index settings failed:", err)
		os.Exit(3)
	}
	printed := follower.sequence
	for {
		if err := pull(writer, follower, 1<<(10+rand.IntN(12))); err != nil {
			fmt.Fprintln(os.Stderr, "The follower's pull failed:", err)
			os.Exit(3)
		}
		if err := follower.WriteIndexIfDue(); err != nil {
			fmt.Fprintln(os.Stderr, "The follower's index file failed:", err)
			os.Exit(3)
		}
		if follower.sequence != printed {
			printed = follower.sequence
			fmt.Fprintf(os.Stdout, "follower %d\n", printed)
		}
		if acknowledgments != nil {
			position, err := writer.LogPosition()
			if err != nil {
				fmt.Fprintln(os.Stderr, "The writer's position failed:", err)
				os.Exit(3)
			}
			acknowledgments.Report(FollowerIdentity{1}, 1, follower.sequence, position.Sequence)
		}
		time.Sleep(time.Duration(rand.IntN(5)) * time.Millisecond)
	}
}

// A writerRun is one writer process and what it has printed. followerSequence is the sequence number of the last
// commit that its follower printed.
type writerRun struct {
	command                        *exec.Cmd
	acknowledged, followerSequence atomic.Int64
	started, opened, compacting    atomic.Bool
	starts, compactions            chan struct{}
	finishedQueue                  chan struct{}
	backups                        []printedBackup
}

// A printedBackup is a backup that the writer printed after it returned: its directory and its summary line.
type printedBackup struct{ directory, summary string }

// backupsOf returns the directory that holds the backups of the store in a directory.
func backupsOf(directory string) string { return directory + "-backups" }

// startWriter starts the writer on a directory, with a follower in followerDirectory when one is given.
func startWriter(t *testing.T, directory string, followerDirectory ...string) *writerRun {
	running := &writerRun{starts: make(chan struct{}, 1), compactions: make(chan struct{}, 1), finishedQueue: make(chan struct{})}
	running.command = exec.Command(os.Args[0], "-test.run=^$")
	running.command.Env = append(os.Environ(), "GOLOGDB_WRITER_DIRECTORY="+directory, "GOLOGDB_BACKUP_DIRECTORY="+backupsOf(directory))
	for _, location := range followerDirectory {
		running.command.Env = append(running.command.Env, "GOLOGDB_FOLLOWER_DIRECTORY="+location)
	}
	running.command.Stderr = os.Stderr
	output, err := running.command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := running.command.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(running.finishedQueue)
		lines := bufio.NewScanner(output)
		var began time.Time
		for lines.Scan() {
			switch line := lines.Text(); line {
			case "start":
				began = time.Now()
				running.started.Store(true)
				running.starts <- struct{}{}
			case "open":
				openTime.Store(int64(time.Since(began)))
				running.opened.Store(true)
			case "C":
				began = time.Now()
				running.compacting.Store(true)
				select {
				case running.compactions <- struct{}{}:
				default:
				}
			case "c":
				compactionTime.Store(int64(time.Since(began)))
				running.compacting.Store(false)
			default:
				if number, printed := strings.CutPrefix(line, "follower "); printed {
					n, _ := strconv.ParseInt(number, 10, 64)
					running.followerSequence.Store(n)
					continue
				}
				if to, summary, printed := strings.Cut(strings.TrimPrefix(line, "backup "), "\t"); printed && strings.HasPrefix(line, "backup ") {
					running.backups = append(running.backups, printedBackup{to, summary})
					continue
				}
				n, err := strconv.ParseInt(line, 10, 64)
				if err != nil {
					t.Errorf("the writer printed the line %q", line)
				}
				running.acknowledged.Store(n)
			}
		}
	}()
	return running
}

// stop stops the writer for good and returns the last commit it printed. The pipe holds every line the
// writer printed, and the reader has parsed all of them once it reaches the end of the pipe.
func (running *writerRun) stop() int {
	running.command.Process.Signal(syscall.SIGSTOP)
	running.command.Process.Kill()
	<-running.finishedQueue
	running.command.Wait()
	return int(running.acknowledged.Load())
}

// waitAcknowledged fails the test unless the writer prints a commit within 5 seconds, because the stores keep
// their sequence across rounds and a round without a printed commit has no count to bound them by.
func (running *writerRun) waitAcknowledged(t *testing.T, round int) {
	for deadline := time.Now().Add(5 * time.Second); running.acknowledged.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			running.stop()
			t.Fatalf("round %d: the writer acknowledged nothing in 5 seconds", round)
		}
	}
}

func (running *writerRun) kill(t *testing.T, last int) {
	running.command.Process.Kill()
	<-running.finishedQueue
	running.command.Wait()
	if int(running.acknowledged.Load()) != last {
		t.Fatalf("the stopped writer printed more acknowledgements")
	}
}

// The last open and the last requested compaction took these times, in nanoseconds.
var openTime, compactionTime atomic.Int64

// after waits for a signal for at most 5 seconds and then for a random time below one and a half
// times what the signaled work took last, so most of the waits end inside that work.
func after(signal chan struct{}, random *rand.Rand, took *atomic.Int64) {
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
	}
	time.Sleep(time.Duration(random.Int64N(took.Load()*3/2 + 1)))
}

var (
	powerRoundCount = flag.Int("powerrounds", 20, "the number of rounds of each real-disk test")
	powerRecovery   = flag.Bool("powerrecovery", false, "cut the power a second time in each round, while the store opens again")
)

// powerRounds starts the writer, stops it, cuts the power, restores it, and checks the store, once in
// each round. The store must hold the commits up to the last printed number or the one after.
// Every second round stops the writer just after it starts a compaction.
func powerRounds(t *testing.T, directory string, rounds int, cut, restore func() error) {
	random := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1))
	model, modelAt := map[string]string{}, 0
	verified, compacting, recovering := 0, 0, 0
	fail := func(round int, format string, arguments ...any) {
		entries, _ := os.ReadDir(directory)
		var names []string
		for _, entry := range entries {
			if fileInformation, err := entry.Info(); err == nil {
				names = append(names, fmt.Sprintf("%s %d", entry.Name(), fileInformation.Size()))
			}
		}
		t.Fatalf("round %d: %s, and the directory holds [%s]", round, fmt.Sprintf(format, arguments...), strings.Join(names, ", "))
	}
	// The model after a commit is the same whatever the history, so one map serves each backup that is
	// not behind the one before it.
	backupModel, backupAt, backupsVerified := map[string]string{}, 0, 0
	checkBackups := func(round int, running *writerRun) {
		for _, printed := range running.backups {
			summary, err := Verify(printed.directory)
			if err != nil || summary.String() != printed.summary {
				fail(round, "the printed backup %s fails verify with %v or holds %v, and the writer printed %q", printed.directory, err, summary, printed.summary)
			}
			restored, err := openGuarded(disk{}, printed.directory)
			if err != nil {
				fail(round, "the printed backup %s fails to open with %v", printed.directory, err)
			}
			if backupAt > int(summary.Sequence) {
				backupModel, backupAt = map[string]string{}, 0
			}
			for ; backupAt < int(summary.Sequence); backupAt++ {
				applyStep(backupModel, writerStep(backupAt+1))
			}
			if found, err := contents(restored); err != nil || !maps.Equal(found, backupModel) {
				fail(round, "the printed backup %s holds %s, %v, and the store held %s after commit %d", printed.directory, short(found), err, short(backupModel), backupAt)
			}
			restored.Close()
		}
		backupsVerified += len(running.backups)
		os.RemoveAll(backupsOf(directory))
	}
	for round := range rounds {
		running := startWriter(t, directory)
		running.waitAcknowledged(t, round)
		time.Sleep(time.Duration(200+random.IntN(1500)) * time.Millisecond)
		if round%2 == 1 {
			select {
			case <-running.compactions:
			default:
			}
			after(running.compactions, random, &compactionTime)
		}
		last := running.stop()
		if running.compacting.Load() {
			compacting++
		}
		if err := cut(); err != nil {
			fail(round, "the power cut failed with %v", err)
		}
		running.kill(t, last)
		if err := restore(); err != nil {
			fail(round, "the restore failed with %v", err)
		}
		checkBackups(round, running)
		if last == 0 {
			fail(round, "the writer acknowledged nothing")
		}
		low, high := last, last+1
		// A second writer on the restored disk meets a second cut, in half of the rounds during its open.
		if *powerRecovery {
			running := startWriter(t, directory)
			if round%4 < 2 {
				after(running.starts, random, &openTime)
			} else {
				time.Sleep(time.Duration(random.IntN(150)) * time.Millisecond)
			}
			again := running.stop()
			if running.started.Load() && !running.opened.Load() {
				recovering++
			}
			if err := cut(); err != nil {
				fail(round, "the second power cut failed with %v", err)
			}
			running.kill(t, again)
			if err := restore(); err != nil {
				fail(round, "the second restore failed with %v", err)
			}
			checkBackups(round, running)
			// The second writer continues from what the first cut left, and its own last commit may be whole.
			if high = last + 2; again > 0 {
				low, high = again, again+1
			}
		}
		store, err := openGuarded(disk{}, directory)
		if err != nil {
			fail(round, "the open after %d acknowledged commits failed with %v", low, err)
		}
		found, err := contents(store)
		if err != nil {
			fail(round, "the read failed with %v", err)
		}
		holds, _ := strconv.Atoi(found["seq"])
		if holds < low || holds > high {
			fail(round, "the writer printed %d and the store holds commit %d", low, holds)
		}
		for modelAt < holds {
			modelAt++
			applyStep(model, writerStep(modelAt))
		}
		if !maps.Equal(found, model) {
			fail(round, "the store's contents differ from those after commit %d", holds)
		}
		store.Close()
		verified = low
	}
	t.Logf("The last open took %v and the last requested compaction took %v.", time.Duration(openTime.Load()), time.Duration(compactionTime.Load()))
	t.Logf("%d rounds ran with %d cuts inside a requested compaction and %d second cuts inside the open, and %d acknowledged commits and %d backups were verified.", rounds, compacting, recovering, verified, backupsVerified)
}

// TestKillOnDisk kills the writer and leaves the power on, so the page cache stays intact.
func TestKillOnDisk(t *testing.T) {
	nothing := func() error { return nil }
	powerRounds(t, t.TempDir(), *powerRoundCount, nothing, nothing)
}
