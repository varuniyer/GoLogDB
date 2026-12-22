package store

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
)

// A step of a workload is a commit, a compact, or a reopen, as its name says. A commit with
// a condition changes the store only when the store holds the condition's value under its key, or
// when absent is set and the store lacks the key. A commit with a range deletes the range's first
// limit keys after its changes, the keys that the changes put included.
type step struct {
	name      string
	changes   []change
	condition *valueCondition
	deletion  *rangeDeletion
}

type rangeDeletion struct {
	start, end string
	hasEnd     bool
	limit      int
}

type valueCondition struct {
	key    string
	value  string
	absent bool
}

// holds reports whether a condition holds for what the store or the model has under its key.
func (conditionToCheck *valueCondition) holds(value string, found bool) bool {
	return found != conditionToCheck.absent && (!found || value == conditionToCheck.value)
}

var errCondition = errors.New("the condition fails")

func commitStep(store *Store, workloadStep step) error {
	defer store.CompactIfDue()
	return store.Update(func(transaction *Transaction) error {
		if conditionToCheck := workloadStep.condition; conditionToCheck != nil {
			value, _, found, err := transaction.Get([]byte(conditionToCheck.key))
			if err != nil {
				return err
			}
			if !conditionToCheck.holds(string(value), found) {
				return errCondition
			}
		}
		for _, currentChange := range workloadStep.changes {
			if currentChange.isDelete {
				transaction.Delete([]byte(currentChange.key))
			} else {
				transaction.Put([]byte(currentChange.key), currentChange.value)
			}
		}
		if rangeDelete := workloadStep.deletion; rangeDelete != nil {
			transaction.DeleteRange(Range{Start: []byte(rangeDelete.start), End: []byte(rangeDelete.end), HasEnd: rangeDelete.hasEnd}, rangeDelete.limit)
		}
		return nil
	})
}

// runStep runs a step on a store and returns the store that the step leaves open.
func runStep(store *Store, files fileSystem, workloadStep step) (*Store, error) {
	switch workloadStep.name {
	case "compact":
		return store, store.Compact()
	case "reopen":
		store.Close()
		return openOn(files, "d")
	}
	return store, commitStep(store, workloadStep)
}

// equalTo returns the test of whether a model equals the contents that a store holds.
func equalTo(found map[string]string) func(map[string]string) bool {
	return func(model map[string]string) bool { return maps.Equal(found, model) }
}

// applyStep applies a commit to the model and reports whether its condition held.
func applyStep(model map[string]string, workloadStep step) bool {
	if conditionToCheck := workloadStep.condition; conditionToCheck != nil {
		if value, found := model[conditionToCheck.key]; !conditionToCheck.holds(value, found) {
			return false
		}
	}
	for _, currentChange := range workloadStep.changes {
		if currentChange.isDelete {
			delete(model, currentChange.key)
		} else {
			model[currentChange.key] = string(currentChange.value)
		}
	}
	if rangeDelete := workloadStep.deletion; rangeDelete != nil {
		for _, key := range firstKeysInRange(model, rangeDelete.start, rangeDelete.end, rangeDelete.hasEnd, rangeDelete.limit) {
			delete(model, key)
		}
	}
	return true
}

// firstKeysInRange returns the first limit keys of a model in [start, end), in key order, or from start on without an end.
func firstKeysInRange(model map[string]string, start, end string, hasEnd bool, limit int) []string {
	inRange := slices.DeleteFunc(slices.Sorted(maps.Keys(model)), func(key string) bool { return key < start || hasEnd && key >= end })
	return inRange[:min(limit, len(inRange))]
}

// contents reads every key through a scan and checks each against a get.
func contents(store *Store) (map[string]string, error) {
	stored := map[string]string{}
	err := store.View(func(reader Reader) error {
		entries, _, err := reader.Scan(Range{}, false, math.MaxInt)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			got, version, found, err := reader.Get(entry.Key)
			if err != nil {
				return err
			}
			if !found || string(got) != string(entry.Value) || version != entry.Version {
				return fmt.Errorf("get(%q) = %q, version %d, found %v and the scan gave %q, version %d", entry.Key, got, version, found, entry.Value, entry.Version)
			}
			stored[string(entry.Key)] = string(entry.Value)
		}
		return nil
	})
	return stored, err
}

// openGuarded opens a store and turns a panic of the open into an error.
func openGuarded(files fileSystem, directory string) (store *Store, err error) {
	defer func() {
		if panicValue := recover(); panicValue != nil {
			err = fmt.Errorf("open panicked: %v", panicValue)
		}
	}()
	if store, err = openOn(files, directory); err == nil {
		err = checkDeletedKeys(store)
	}
	return store, err
}

// replayOf opens a copy of files by replaying the whole data log and returns an error when the copy holds a state
// other than store's.
func replayOf(store *Store, files map[string][]byte) (*Store, error) {
	replayed, err := openWith(newMemoryFileSystem(files), "d", false)
	if err != nil {
		return nil, fmt.Errorf("the replay of the data log fails: %w", err)
	}
	if difference := compareStores(store, replayed); difference != "" {
		return nil, fmt.Errorf("the open and a replay of the data log differ in %s", difference)
	}
	return replayed, nil
}

func short(model map[string]string) string {
	keys := make([]string, 0, len(model))
	for key := range model {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var builder strings.Builder
	for _, key := range keys {
		value := model[key]
		if len(value) > 12 {
			value = fmt.Sprintf("%s...(%d)", value[:12], len(value))
		}
		fmt.Fprintf(&builder, "%s=%s ", key, value)
	}
	return builder.String()
}

// workload returns a fixed sequence with puts, deletes, overwrites, conditional batches that hold and
// that fail, values of several sizes, three requested compactions, one compaction that a commit makes due,
// and two reopens.
func workload(seed uint64) []step {
	random := rand.New(rand.NewPCG(seed, 1))
	var steps []step
	value := func(n int) []byte {
		buffer := make([]byte, n)
		for i := range buffer {
			buffer[i] = byte('a' + random.IntN(26))
		}
		return buffer
	}
	put := func(key string, n int) change { return change{key: key, value: value(n)} }
	commit := func(changes ...change) { steps = append(steps, step{name: "commit", changes: changes}) }
	counter := 0
	batch := func() {
		workloadStep := step{name: "commit", condition: &valueCondition{key: "counter", value: fmt.Sprint(counter), absent: counter == 0}}
		counter++
		workloadStep.changes = append(workloadStep.changes, change{key: "counter", value: []byte(fmt.Sprint(counter))})
		for i := range 4 {
			workloadStep.changes = append(workloadStep.changes, put(fmt.Sprintf("batch/%d/%d", counter%3, i), 5+random.IntN(40)))
		}
		if counter%2 == 0 {
			workloadStep.changes = append(workloadStep.changes, change{key: "batch/flag", isDelete: true})
		} else {
			workloadStep.changes = append(workloadStep.changes, put("batch/flag", 3))
		}
		steps = append(steps, workloadStep)
		// The same condition fails the second time, because the first batch raised the counter.
		steps = append(steps, step{name: "commit", condition: workloadStep.condition, changes: []change{put("never", 9)}})
	}
	for i := range 6 {
		commit(put(fmt.Sprintf("k%02d", i), 1+random.IntN(30)))
	}
	batch()
	commit(change{key: "k01", isDelete: true})
	// The range delete takes the key that the same commit puts, and its limit leaves one key.
	steps = append(steps, step{name: "commit", changes: []change{put("rd/3", 7), put("rd/1", 9), put("rd/2", 4)},
		deletion: &rangeDeletion{start: "rd/", end: "rd0", hasEnd: true, limit: 2}})
	commit(put("k02", 300), put("big", 2000))
	batch()
	steps = append(steps, step{name: "compact"})
	commit(put("k03", 17))
	commit(change{key: "k04", isDelete: true}, put("k10", 0), put("k11", 64))
	batch()
	steps = append(steps, step{name: "reopen"})
	commit(put("k12", 8))
	steps = append(steps, step{name: "commit", deletion: &rangeDeletion{start: "batch/1", end: "batch/3", hasEnd: true, limit: 100}})
	commit(change{key: "missing", isDelete: true})
	steps = append(steps, step{name: "compact"})
	steps = append(steps, step{name: "compact"})
	batch()
	commit(put("k00", 40), change{key: "k00", isDelete: true}, put("k00", 5))
	// These overwrites grow the log past four times the live bytes, so one of them makes a compaction due.
	for i := range 14 {
		commit(put("big", 2000-i))
	}
	batch()
	steps = append(steps, step{name: "reopen"})
	commit(put("k13", 21))
	batch()
	commit(change{key: "big", isDelete: true})
	return steps
}

func TestMain(m *testing.M) {
	if directory := os.Getenv("GOLOGDB_WRITER_DIRECTORY"); directory != "" {
		writer(directory, os.Getenv("GOLOGDB_BACKUP_DIRECTORY"))
	}
	if directory := os.Getenv("GOLOGDB_OPEN_DIRECTORY"); directory != "" {
		if _, err := Open(directory); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	// The low limits make a compaction write many records and make one due in a small workload.
	groupBytes, compactionMinimumExtraBytes = 64, 64
	os.Exit(m.Run())
}

// An acknowledgement is of a commit that changed the store: the counts of the disk's operations when it
// started and when the store acknowledged it, and the model after it.
type acknowledgement struct {
	start, ack int
	after      map[string]string
}

// runClean runs a workload without faults, compares the store with the model after each step, and
// returns the commits that changed the store.
func runClean(t *testing.T, memory *memoryFileSystem, files fileSystem, steps []step) []acknowledgement {
	store, err := openOn(files, "d")
	if err != nil {
		t.Fatal(err)
	}
	model := map[string]string{}
	var commits []acknowledgement
	for i, workloadStep := range steps {
		start := memory.operationCount()
		store, err = runStep(store, files, workloadStep)
		if workloadStep.name == "commit" {
			if applyStep(model, workloadStep) {
				if memory.operationCount() > start {
					commits = append(commits, acknowledgement{start: start, ack: memory.operationCount(), after: maps.Clone(model)})
				}
			} else if err == errCondition {
				err = nil
			} else {
				t.Fatalf("step %d: a commit whose condition fails returned %v", i, err)
			}
		}
		if err != nil {
			t.Fatalf("step %d (%s): %v", i, workloadStep.name, err)
		}
		found, err := contents(store)
		if err != nil || !maps.Equal(found, model) {
			t.Fatalf("step %d: the store holds %s and the model %s (%v)", i, short(found), short(model), err)
		}
	}
	return commits
}

// TestWorkloadOnMemFS runs each workload on the test double and requires more renames than the
// workload requests compactions, so a commit made one due.
func TestWorkloadOnMemFS(t *testing.T) {
	for seed := uint64(1); seed <= 3; seed++ {
		memory := newMemoryFileSystem(nil)
		steps := workload(seed)
		commits := runClean(t, memory, memory, steps)
		requested := 0
		for _, workloadStep := range steps {
			if workloadStep.name == "compact" {
				requested++
			}
		}
		if len(commits) == 0 || memory.counts["rename"] <= requested {
			t.Errorf("workload %d: %d commits changed the store, and %d renames followed %d requested compactions", seed, len(commits), memory.counts["rename"], requested)
		}
	}
}
