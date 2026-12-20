package store

import (
	"bufio"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// writerStep is commit number i of the writer process, which a reader can compute again.
func writerStep(i int) step {
	st := step{name: "commit", changes: []change{
		{key: "seq", value: []byte(strconv.Itoa(i))},
		{key: fmt.Sprintf("k/%03d", i%300), value: []byte(strings.Repeat(fmt.Sprintf("%08d", i), 1+i%40))},
	}}
	if i%3 == 0 {
		st.changes = append(st.changes, change{key: fmt.Sprintf("k/%03d", i*7%300), isDelete: true})
	}
	if i%50 == 0 {
		st.changes = append(st.changes, change{key: fmt.Sprintf("big/%d", i/50%48), value: []byte(strings.Repeat(fmt.Sprintf("%016d", i), 1280))})
	}
	return st
}

// writer is the second process of a test that stops a running store. It commits without end, prints
// each commit's number once the store acknowledges it, and requests a compaction every 100 commits.
// It prints a line before and after its open and around each requested compaction.
func writer(directory string) {
	groupBytes, compactSlack = 8192, 1<<20
	var files fileSystem = disk{}
	if os.Getenv("GOLOGDB_WRITER_SYNC_DOES_NOTHING") != "" {
		// A store whose sync does nothing is the control, which the power-cut tests must fail.
		files = unsynced{files}
	}
	fmt.Fprintln(os.Stdout, "start")
	s, err := openOn(files, directory)
	if err != nil {
		fmt.Fprintln(os.Stderr, "The writer's open failed:", err)
		os.Exit(3)
	}
	found, err := contents(s)
	if err != nil {
		fmt.Fprintln(os.Stderr, "The writer's read failed:", err)
		os.Exit(3)
	}
	fmt.Fprintln(os.Stdout, "open")
	last, _ := strconv.Atoi(found["seq"])
	for i := last + 1; ; i++ {
		if err := commitStep(s, writerStep(i)); err != nil {
			fmt.Fprintln(os.Stderr, "The writer's commit failed:", err)
			os.Exit(3)
		}
		fmt.Fprintln(os.Stdout, i)
		if i%100 == 0 {
			fmt.Fprintln(os.Stdout, "C")
			if err := s.Compact(); err != nil {
				fmt.Fprintln(os.Stderr, "The writer's compaction failed:", err)
				os.Exit(3)
			}
			fmt.Fprintln(os.Stdout, "c")
		}
	}
}

// A writerRun is one writer process and what it has printed.
type writerRun struct {
	command                     *exec.Cmd
	acknowledged                atomic.Int64
	started, opened, compacting atomic.Bool
	starts, compactions         chan struct{}
	drained                     chan struct{}
}

func startWriter(t *testing.T, directory string) *writerRun {
	w := &writerRun{starts: make(chan struct{}, 1), compactions: make(chan struct{}, 1), drained: make(chan struct{})}
	w.command = exec.Command(os.Args[0], "-test.run=^$")
	w.command.Env = append(os.Environ(), "GOLOGDB_WRITER_DIRECTORY="+directory)
	w.command.Stderr = os.Stderr
	output, err := w.command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.command.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(w.drained)
		lines := bufio.NewScanner(output)
		var began time.Time
		for lines.Scan() {
			switch line := lines.Text(); line {
			case "start":
				began = time.Now()
				w.started.Store(true)
				w.starts <- struct{}{}
			case "open":
				openTime.Store(int64(time.Since(began)))
				w.opened.Store(true)
			case "C":
				began = time.Now()
				w.compacting.Store(true)
				select {
				case w.compactions <- struct{}{}:
				default:
				}
			case "c":
				compactionTime.Store(int64(time.Since(began)))
				w.compacting.Store(false)
			default:
				n, err := strconv.ParseInt(line, 10, 64)
				if err != nil {
					t.Errorf("the writer printed the line %q", line)
				}
				w.acknowledged.Store(n)
			}
		}
	}()
	return w
}

// stop stops the writer and returns the last commit it printed. A stopped writer has printed every
// line it will print.
func (w *writerRun) stop() int {
	w.command.Process.Signal(syscall.SIGSTOP)
	time.Sleep(100 * time.Millisecond)
	return int(w.acknowledged.Load())
}

func (w *writerRun) kill(t *testing.T, last int) {
	w.command.Process.Kill()
	<-w.drained
	w.command.Wait()
	if int(w.acknowledged.Load()) != last {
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
			if info, err := entry.Info(); err == nil {
				names = append(names, fmt.Sprintf("%s %d", entry.Name(), info.Size()))
			}
		}
		t.Fatalf("round %d: %s, and the directory holds [%s]", round, fmt.Sprintf(format, arguments...), strings.Join(names, ", "))
	}
	for round := range rounds {
		w := startWriter(t, directory)
		time.Sleep(time.Duration(200+random.IntN(1500)) * time.Millisecond)
		if round%2 == 1 {
			select {
			case <-w.compactions:
			default:
			}
			after(w.compactions, random, &compactionTime)
		}
		last := w.stop()
		if w.compacting.Load() {
			compacting++
		}
		if err := cut(); err != nil {
			fail(round, "the power cut failed with %v", err)
		}
		w.kill(t, last)
		if err := restore(); err != nil {
			fail(round, "the restore failed with %v", err)
		}
		if last == 0 {
			fail(round, "the writer acknowledged nothing")
		}
		low, high := last, last+1
		// A second writer on the restored disk meets a second cut, in half of the rounds during its open.
		if *powerRecovery {
			w := startWriter(t, directory)
			if round%4 < 2 {
				after(w.starts, random, &openTime)
			} else {
				time.Sleep(time.Duration(random.IntN(150)) * time.Millisecond)
			}
			again := w.stop()
			if w.started.Load() && !w.opened.Load() {
				recovering++
			}
			if err := cut(); err != nil {
				fail(round, "the second power cut failed with %v", err)
			}
			w.kill(t, again)
			if err := restore(); err != nil {
				fail(round, "the second restore failed with %v", err)
			}
			// The second writer continues from what the first cut left, and its own last commit may be whole.
			if high = last + 2; again > 0 {
				low, high = again, again+1
			}
		}
		s, err := openGuarded(disk{}, directory)
		if err != nil {
			fail(round, "the open after %d acknowledged commits failed with %v", low, err)
		}
		found, err := contents(s)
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
		s.Close()
		verified = low
	}
	t.Logf("The last open took %v and the last requested compaction took %v.", time.Duration(openTime.Load()), time.Duration(compactionTime.Load()))
	t.Logf("%d rounds ran with %d cuts inside a requested compaction and %d second cuts inside the open, and %d acknowledged commits were verified.", rounds, compacting, recovering, verified)
}

// TestKillOnDisk kills the writer and leaves the power on, so the page cache survives.
func TestKillOnDisk(t *testing.T) {
	nothing := func() error { return nil }
	powerRounds(t, t.TempDir(), *powerRoundCount, nothing, nothing)
}
