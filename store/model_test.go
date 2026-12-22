package store

import (
	"bytes"
	"flag"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

var (
	modelSeeds = flag.Int("modelseeds", 200, "the number of fixed seeds of the model test")
	modelTime  = flag.Duration("modeltime", 3*time.Second, "how long the model test runs on seeds from the clock")
)

// modelBackups counts the backups that the model test took, and modelPulls the pulls of its follower.
var modelBackups, modelPulls atomic.Int64

// runModel applies random operations to the store and to a map, reopens the store, cuts the power,
// backs the store up, and compares the full contents after each. With onDisk it runs on the real disk,
// where an open while the earlier store's files stay open takes the place of a power cut.
func runModel(seed uint64, operations int, directory string, onDisk, compress bool) (restarts int, err error) {
	random := rand.New(rand.NewPCG(seed, 99))
	memory := newMemoryFileSystem(nil)
	open := func() (*Store, error) {
		var store *Store
		var err error
		if onDisk {
			store, err = openGuarded(disk{}, directory)
		} else {
			store, err = openGuarded(memory, directory)
		}
		if err == nil && compress {
			err = store.SetCompression(16, 1+int(seed%9))
		}
		return store, err
	}
	store, err := open()
	if err != nil {
		return 0, err
	}
	// The follower holds a prefix of the primary's history on a disk of its own, which a power cut of the
	// primary leaves alone.
	followerMemory, followerDirectory := newMemoryFileSystem(nil), ""
	if onDisk {
		if followerDirectory, err = os.MkdirTemp(filepath.Dir(directory), "follower"); err != nil {
			return 0, err
		}
	}
	openFollower := func() (*Store, error) {
		if onDisk {
			return openGuarded(disk{}, followerDirectory)
		}
		return openGuarded(followerMemory, "f")
	}
	follower, err := openFollower()
	if err != nil {
		return 0, err
	}
	model := map[string]string{}
	if compress && seed%2 == 0 {
		dictionary := bytes.Repeat([]byte("abcdefghijklmnopqrstuvwxyz"), 20)
		if err := store.Update(func(transaction *Transaction) error { return transaction.SetCompressionDictionary(1, dictionary) }); err != nil {
			return 0, err
		}
		model[dictionaryKey(1)] = string(dictionary)
	}
	key := func() string { return fmt.Sprintf("%c/key%02d", 'a'+random.IntN(3), random.IntN(25)) }
	value := func() []byte {
		buffer := make([]byte, random.IntN(1+random.IntN(300)))
		for i := range buffer {
			buffer[i] = byte('a' + random.IntN(26))
		}
		return buffer
	}
	commit := func() step {
		workloadStep := step{name: "commit"}
		for range 1 + random.IntN(1+random.IntN(6)) {
			if random.IntN(3) == 0 {
				workloadStep.changes = append(workloadStep.changes, change{key: key(), isDelete: true})
			} else {
				workloadStep.changes = append(workloadStep.changes, change{key: key(), value: value()})
			}
		}
		if random.IntN(6) == 0 {
			start, end := key(), key()
			workloadStep.deletion = &rangeDeletion{start: start[:2], end: end, hasEnd: random.IntN(4) > 0, limit: random.IntN(8)}
		}
		if random.IntN(4) == 0 {
			workloadStep.condition = &valueCondition{key: key()}
			held, found := model[workloadStep.condition.key]
			workloadStep.condition.value, workloadStep.condition.absent = held, !found
			if random.IntN(2) == 0 {
				workloadStep.condition.value, workloadStep.condition.absent = held+"x", false
			}
		}
		return workloadStep
	}
	compare := func(when string) error {
		found, err := contents(store)
		if err != nil {
			return fmt.Errorf("%s: %w", when, err)
		}
		if !maps.Equal(found, model) {
			return fmt.Errorf("%s: the store holds %s and the model %s", when, short(found), short(model))
		}
		return nil
	}
	// A backup that the store takes between two operations holds the model at that point, with each
	// entry's version and the sequence number. The backups stay as they are through the later operations.
	type backup struct {
		open     func() (*Store, error)
		model    map[string]string
		entries  []Entry
		sequence uint64
	}
	var backups []backup
	checkBackup := func(backupUnderCheck backup, when string) error {
		restored, err := backupUnderCheck.open()
		if err != nil {
			return fmt.Errorf("%s: open a backup: %w", when, err)
		}
		found, err := contents(restored)
		if err != nil {
			return fmt.Errorf("%s: read a backup: %w", when, err)
		}
		entries, err := entriesOf(restored)
		if err != nil || !maps.Equal(found, backupUnderCheck.model) || !reflect.DeepEqual(entries, backupUnderCheck.entries) || restored.sequence != backupUnderCheck.sequence {
			return fmt.Errorf("%s: a backup holds %s with sequence %d, %v, and the store held %s with sequence %d at the backup", when, short(found), restored.sequence, err, short(backupUnderCheck.model), backupUnderCheck.sequence)
		}
		return nil
	}
	for i := range operations {
		when := fmt.Sprintf("seed %d, operation %d", seed, i)
		switch percentile := random.IntN(100); {
		case percentile < 54:
			workloadStep := commit()
			err := commitStep(store, workloadStep)
			if applied := applyStep(model, workloadStep); (applied && err != nil) || (!applied && err != errCondition) {
				return restarts, fmt.Errorf("%s: a commit returned %v", when, err)
			}
		case percentile < 62:
			wanted := key()
			var got []byte
			var found bool
			err := store.View(func(reader Reader) (err error) {
				got, _, found, err = reader.Get([]byte(wanted))
				return err
			})
			if held, expected := model[wanted]; err != nil || found != expected || string(got) != held {
				return restarts, fmt.Errorf("%s: get(%s) = %q, %v, %v and the model holds %q, %v", when, wanted, got, found, err, held, expected)
			}
		case percentile < 70:
			prefix := fmt.Sprintf("%c/key%d", 'a'+random.IntN(3), random.IntN(3))
			var got []string
			err := store.View(func(reader Reader) error {
				entries, _, err := reader.Scan(Range{Prefix: []byte(prefix)}, false, math.MaxInt)
				for _, entry := range entries {
					got = append(got, string(entry.Key)+"="+string(entry.Value))
				}
				return err
			})
			var expected []string
			for key, value := range model {
				if strings.HasPrefix(key, prefix) {
					expected = append(expected, key+"="+value)
				}
			}
			sort.Strings(expected)
			if err != nil || strings.Join(got, "\n") != strings.Join(expected, "\n") {
				return restarts, fmt.Errorf("%s: scan(%s) gave %d keys and the model %d (%v)", when, prefix, len(got), len(expected), err)
			}
		case percentile < 74:
			var backupUnderCheck backup
			if onDisk {
				to, err := os.MkdirTemp(filepath.Dir(directory), "backup")
				if err != nil {
					return restarts, err
				}
				if _, err := Backup(directory, to); err != nil {
					return restarts, fmt.Errorf("%s: backup: %w", when, err)
				}
				backupUnderCheck.open = func() (*Store, error) { return openGuarded(disk{}, to) }
			} else {
				destination := newMemoryFileSystem(nil)
				if _, err := backupOn(memory, destination, directory, "b"); err != nil {
					return restarts, fmt.Errorf("%s: backup: %w", when, err)
				}
				backupUnderCheck.open = func() (*Store, error) { return openGuarded(newMemoryFileSystem(destination.volatile()), "b") }
			}
			var err error
			if backupUnderCheck.entries, err = entriesOf(store); err != nil {
				return restarts, err
			}
			backupUnderCheck.model, backupUnderCheck.sequence = maps.Clone(model), store.sequence
			if err := checkBackup(backupUnderCheck, when); err != nil {
				return restarts, err
			}
			backups = append(backups, backupUnderCheck)
			modelBackups.Add(1)
		case percentile < 80:
			// A follower holds at most the primary's sequence, and after a pull it holds the model.
			if follower.sequence > store.sequence {
				return restarts, fmt.Errorf("%s: the follower is at sequence %d, ahead of the primary's %d", when, follower.sequence, store.sequence)
			}
			if err := pull(store, follower, 1+random.IntN(1<<random.IntN(16))); err != nil {
				return restarts, fmt.Errorf("%s: pull: %w", when, err)
			}
			modelPulls.Add(1)
			if found, err := contents(follower); err != nil || !maps.Equal(found, model) || follower.sequence != store.sequence {
				return restarts, fmt.Errorf("%s: the follower holds %s at sequence %d, %v, and the model %s at %d", when, short(found), follower.sequence, err, short(model), store.sequence)
			}
		case percentile < 83:
			held, heldSequence := mustContents(follower), follower.sequence
			follower.Close()
			if follower, err = openFollower(); err != nil {
				return restarts, fmt.Errorf("%s: open the follower after a restart: %w", when, err)
			}
			if found := mustContents(follower); !maps.Equal(found, held) || follower.sequence != heldSequence {
				return restarts, fmt.Errorf("%s: the follower held %s at sequence %d and holds %s at %d after a restart", when, short(held), heldSequence, short(found), follower.sequence)
			}
		case percentile < 88:
			if err := store.Compact(); err != nil {
				return restarts, fmt.Errorf("%s: compact: %w", when, err)
			}
		case percentile < 92 || onDisk:
			if percentile < 92 {
				store.Close()
			}
			restarts++
			if store, err = open(); err != nil {
				return restarts, fmt.Errorf("%s: open after a restart: %w", when, err)
			}
			if err := compare(when + ", after a restart"); err != nil {
				return restarts, err
			}
		default:
			// The power is cut after up to seven more disk operations. The commit that the cut
			// interrupts returns an error and may or may not hold afterwards.
			memory.mutex.Lock()
			memory.cutting = true
			if memory.cutAt = len(memory.operations) + random.IntN(8); memory.cutAt == len(memory.operations) {
				memory.stopped = true
			}
			memory.mutex.Unlock()
			var uncertain *step
			for uncertain == nil {
				if random.IntN(5) == 0 {
					if store.Compact() != nil {
						break
					}
					continue
				}
				workloadStep := commit()
				err := commitStep(store, workloadStep)
				if err == nil {
					applyStep(model, workloadStep)
				} else if err != errCondition {
					uncertain = &workloadStep
				} else if applyStep(maps.Clone(model), workloadStep) {
					return restarts, fmt.Errorf("%s: a commit whose condition holds was refused", when)
				}
				memory.mutex.Lock()
				stopped := memory.stopped
				memory.mutex.Unlock()
				if stopped && uncertain == nil {
					break
				}
			}
			with := maps.Clone(model)
			if uncertain != nil {
				applyStep(with, *uncertain)
			}
			// A backup of the bytes that the process left in the page cache holds the model, or the commit
			// that the cut interrupted when its marker reached the cache.
			cached := newMemoryFileSystem(nil)
			if _, err := backupOn(newMemoryFileSystem(memory.volatile()), cached, "d", "b"); err != nil {
				return restarts, fmt.Errorf("%s: backup of the page cache after a cut: %w", when, err)
			}
			if restored, err := openGuarded(newMemoryFileSystem(cached.volatile()), "b"); err != nil {
				return restarts, fmt.Errorf("%s: open the backup of the page cache: %w", when, err)
			} else if found, err := contents(restored); err != nil || !maps.Equal(found, model) && !maps.Equal(found, with) {
				return restarts, fmt.Errorf("%s: the backup of the page cache holds %s, %v, and the model holds %s", when, short(found), err, short(model))
			}
			// One power cut in four keeps the durable bytes alone, and the others draw each choice.
			base := memory.powerCutBaseAfter(memory.operationCount())
			uncertainChanges := base.uncertainChanges(random)
			choice := make([]int, len(uncertainChanges))
			if random.IntN(4) > 0 {
				for i := range choice {
					choice[i] = random.IntN(uncertainChanges[i].options)
				}
			}
			files, description := base.filesAfterChoice(uncertainChanges, choice)
			memory = newMemoryFileSystem(files)
			restarts++
			if store, err = open(); err != nil {
				return restarts, fmt.Errorf("%s: open after a power cut that left [%s]: %w", when, description, err)
			}
			found, err := contents(store)
			if err != nil {
				return restarts, fmt.Errorf("%s: read after a power cut: %w", when, err)
			}
			if !maps.Equal(found, model) && !maps.Equal(found, with) {
				return restarts, fmt.Errorf("%s: after a power cut that left [%s] the store holds %s and the model %s", when, description, short(found), short(model))
			}
			model = found
		}
	}
	for n, backupUnderCheck := range backups {
		if err := checkBackup(backupUnderCheck, fmt.Sprintf("seed %d, at the end, backup %d of %d", seed, n+1, len(backups))); err != nil {
			return restarts, err
		}
	}
	if err := pull(store, follower, 1<<20); err != nil {
		return restarts, fmt.Errorf("seed %d, at the end: pull: %w", seed, err)
	}
	if found := mustContents(follower); !maps.Equal(found, model) || follower.sequence != store.sequence {
		return restarts, fmt.Errorf("seed %d, at the end: the follower holds %s at sequence %d and the model %s at %d", seed, short(found), follower.sequence, short(model), store.sequence)
	}
	return restarts, compare(fmt.Sprintf("seed %d, at the end", seed))
}

func TestModel(t *testing.T) {
	restarts, violations := 0, 0
	run := func(seed uint64) {
		n, err := runModel(seed, 400, "d", false, false)
		restarts += n
		if err != nil {
			if violations++; violations <= 5 {
				t.Error(err)
			}
		}
	}
	for seed := 1; seed <= *modelSeeds; seed++ {
		run(uint64(seed))
	}
	t.Logf("%d fixed seeds of 400 operations ran with %d restarts and %d violations.", *modelSeeds, restarts, violations)
	t.Logf("The model test has taken %d backups and pulled into its follower %d times so far.", modelBackups.Load(), modelPulls.Load())
	fixed, fixedViolations := restarts, violations
	started, seeds := time.Now(), 0
	for time.Since(started) < *modelTime {
		run(uint64(time.Now().UnixNano()))
		seeds++
	}
	t.Logf("%d seeds from the clock ran in %v with %d restarts and %d violations.", seeds, modelTime, restarts-fixed, violations-fixedViolations)
}

func TestModelOnDisk(t *testing.T) {
	restarts := 0
	for seed := uint64(1); seed <= 5; seed++ {
		n, err := runModel(seed, 300, t.TempDir(), true, false)
		if restarts += n; err != nil {
			t.Error(err)
		}
	}
	t.Logf("5 seeds of 300 operations ran on the real disk with %d restarts.", restarts)
}

// TestModelCompressed runs the model's operations on a store that compresses values of 16 bytes and more at each level, and
// under a dictionary for the even seeds, so the log holds compressed puts beside raw ones, and the model's follower and backups read them.
func TestModelCompressed(t *testing.T) {
	restarts := 0
	for seed := uint64(1); seed <= 60; seed++ {
		n, err := runModel(seed, 400, "d", false, true)
		if restarts += n; err != nil {
			t.Error(err)
		}
	}
	for seed := uint64(1); seed <= 3; seed++ {
		n, err := runModel(seed, 300, t.TempDir(), true, true)
		if restarts += n; err != nil {
			t.Error(err)
		}
	}
	t.Logf("60 seeds in memory and 3 on the real disk ran with %d restarts.", restarts)
}
