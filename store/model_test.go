package store

import (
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

// modelBackups counts the backups that the model test took.
var modelBackups atomic.Int64

// runModel applies random operations to the store and to a map, reopens the store, cuts the power,
// backs the store up, and compares the full contents after each. With onDisk it runs on the real disk,
// where an open while the earlier store's files stay open takes the place of a power cut.
func runModel(seed uint64, operations int, directory string, onDisk bool) (restarts int, err error) {
	random := rand.New(rand.NewPCG(seed, 99))
	memory := newMemFS(nil)
	open := func() (*Store, error) {
		if onDisk {
			return openGuarded(disk{}, directory)
		}
		return openGuarded(memory, directory)
	}
	s, err := open()
	if err != nil {
		return 0, err
	}
	model := map[string]string{}
	key := func() string { return fmt.Sprintf("%c/key%02d", 'a'+random.IntN(3), random.IntN(25)) }
	value := func() []byte {
		b := make([]byte, random.IntN(1+random.IntN(300)))
		for i := range b {
			b[i] = byte('a' + random.IntN(26))
		}
		return b
	}
	commit := func() step {
		st := step{name: "commit"}
		for range 1 + random.IntN(1+random.IntN(6)) {
			if random.IntN(3) == 0 {
				st.changes = append(st.changes, change{key: key(), isDelete: true})
			} else {
				st.changes = append(st.changes, change{key: key(), value: value()})
			}
		}
		if random.IntN(6) == 0 {
			start, end := key(), key()
			st.deletion = &rangeDeletion{start: start[:2], end: end, hasEnd: random.IntN(4) > 0, limit: random.IntN(8)}
		}
		if random.IntN(4) == 0 {
			st.condition = &valueCondition{key: key()}
			held, found := model[st.condition.key]
			st.condition.value, st.condition.absent = held, !found
			if random.IntN(2) == 0 {
				st.condition.value, st.condition.absent = held+"x", false
			}
		}
		return st
	}
	compare := func(when string) error {
		found, err := contents(s)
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
	checkBackup := func(b backup, when string) error {
		restored, err := b.open()
		if err != nil {
			return fmt.Errorf("%s: open a backup: %w", when, err)
		}
		found, err := contents(restored)
		if err != nil {
			return fmt.Errorf("%s: read a backup: %w", when, err)
		}
		entries, err := entriesOf(restored)
		if err != nil || !maps.Equal(found, b.model) || !reflect.DeepEqual(entries, b.entries) || restored.sequence != b.sequence {
			return fmt.Errorf("%s: a backup holds %s with sequence %d, %v, and the store held %s with sequence %d at the backup", when, short(found), restored.sequence, err, short(b.model), b.sequence)
		}
		return nil
	}
	for i := range operations {
		when := fmt.Sprintf("seed %d, operation %d", seed, i)
		switch r := random.IntN(100); {
		case r < 58:
			st := commit()
			err := commitStep(s, st)
			if applied := applyStep(model, st); (applied && err != nil) || (!applied && err != errCondition) {
				return restarts, fmt.Errorf("%s: a commit returned %v", when, err)
			}
		case r < 68:
			wanted := key()
			var got []byte
			var found bool
			err := s.View(func(r Reader) (err error) {
				got, _, found, err = r.Get([]byte(wanted))
				return err
			})
			if held, expected := model[wanted]; err != nil || found != expected || string(got) != held {
				return restarts, fmt.Errorf("%s: get(%s) = %q, %v, %v and the model holds %q, %v", when, wanted, got, found, err, held, expected)
			}
		case r < 76:
			prefix := fmt.Sprintf("%c/key%d", 'a'+random.IntN(3), random.IntN(3))
			var got []string
			err := s.View(func(r Reader) error {
				entries, _, err := r.Scan(Range{Prefix: []byte(prefix)}, false, math.MaxInt)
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
		case r < 82:
			var b backup
			if onDisk {
				to, err := os.MkdirTemp(filepath.Dir(directory), "backup")
				if err != nil {
					return restarts, err
				}
				if _, err := Backup(directory, to); err != nil {
					return restarts, fmt.Errorf("%s: backup: %w", when, err)
				}
				b.open = func() (*Store, error) { return openGuarded(disk{}, to) }
			} else {
				destination := newMemFS(nil)
				if _, err := backupOn(memory, destination, directory, "b"); err != nil {
					return restarts, fmt.Errorf("%s: backup: %w", when, err)
				}
				b.open = func() (*Store, error) { return openGuarded(newMemFS(destination.volatile()), "b") }
			}
			var err error
			if b.entries, err = entriesOf(s); err != nil {
				return restarts, err
			}
			b.model, b.sequence = maps.Clone(model), s.sequence
			if err := checkBackup(b, when); err != nil {
				return restarts, err
			}
			backups = append(backups, b)
			modelBackups.Add(1)
		case r < 87:
			if err := s.Compact(); err != nil {
				return restarts, fmt.Errorf("%s: compact: %w", when, err)
			}
		case r < 91 || onDisk:
			if r < 91 {
				s.Close()
			}
			restarts++
			if s, err = open(); err != nil {
				return restarts, fmt.Errorf("%s: open after a restart: %w", when, err)
			}
			if err := compare(when + ", after a restart"); err != nil {
				return restarts, err
			}
		default:
			// The power is cut after up to seven more disk operations. The commit that the cut
			// interrupts returns an error and may or may not hold afterwards.
			memory.mu.Lock()
			memory.cutting = true
			if memory.cutAt = len(memory.operations) + random.IntN(8); memory.cutAt == len(memory.operations) {
				memory.stopped = true
			}
			memory.mu.Unlock()
			var uncertain *step
			for uncertain == nil {
				if random.IntN(5) == 0 {
					if s.Compact() != nil {
						break
					}
					continue
				}
				st := commit()
				err := commitStep(s, st)
				if err == nil {
					applyStep(model, st)
				} else if err != errCondition {
					uncertain = &st
				} else if applyStep(maps.Clone(model), st) {
					return restarts, fmt.Errorf("%s: a commit whose condition holds was refused", when)
				}
				memory.mu.Lock()
				stopped := memory.stopped
				memory.mu.Unlock()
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
			cached := newMemFS(nil)
			if _, err := backupOn(newMemFS(memory.volatile()), cached, "d", "b"); err != nil {
				return restarts, fmt.Errorf("%s: backup of the page cache after a cut: %w", when, err)
			}
			if restored, err := openGuarded(newMemFS(cached.volatile()), "b"); err != nil {
				return restarts, fmt.Errorf("%s: open the backup of the page cache: %w", when, err)
			} else if found, err := contents(restored); err != nil || !maps.Equal(found, model) && !maps.Equal(found, with) {
				return restarts, fmt.Errorf("%s: the backup of the page cache holds %s, %v, and the model holds %s", when, short(found), err, short(model))
			}
			// One power cut in four keeps the durable bytes alone, and the others draw each choice.
			base := memory.powerCutBaseAfter(memory.operationCount())
			slots := base.slots(random)
			choice := make([]int, len(slots))
			if random.IntN(4) > 0 {
				for i := range choice {
					choice[i] = random.IntN(slots[i].options)
				}
			}
			files, description := base.materialize(slots, choice)
			memory = newMemFS(files)
			restarts++
			if s, err = open(); err != nil {
				return restarts, fmt.Errorf("%s: open after a power cut that left [%s]: %w", when, description, err)
			}
			found, err := contents(s)
			if err != nil {
				return restarts, fmt.Errorf("%s: read after a power cut: %w", when, err)
			}
			if !maps.Equal(found, model) && !maps.Equal(found, with) {
				return restarts, fmt.Errorf("%s: after a power cut that left [%s] the store holds %s and the model %s", when, description, short(found), short(model))
			}
			model = found
		}
	}
	for n, b := range backups {
		if err := checkBackup(b, fmt.Sprintf("seed %d, at the end, backup %d of %d", seed, n+1, len(backups))); err != nil {
			return restarts, err
		}
	}
	return restarts, compare(fmt.Sprintf("seed %d, at the end", seed))
}

func TestModel(t *testing.T) {
	restarts, violations := 0, 0
	run := func(seed uint64) {
		n, err := runModel(seed, 400, "d", false)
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
	t.Logf("The model test has taken %d backups so far.", modelBackups.Load())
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
		n, err := runModel(seed, 300, t.TempDir(), true)
		if restarts += n; err != nil {
			t.Error(err)
		}
	}
	t.Logf("5 seeds of 300 operations ran on the real disk with %d restarts.", restarts)
}
