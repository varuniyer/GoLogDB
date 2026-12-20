package store

import (
	"flag"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"
	"time"
)

var (
	modelSeeds = flag.Int("modelseeds", 200, "the number of fixed seeds of the model test")
	modelTime  = flag.Duration("modeltime", 3*time.Second, "how long the model test runs on seeds from the clock")
)

// runModel applies random operations to the store and to a map, reopens the store, cuts the power,
// and compares the full contents after each. With onDisk it runs on the real disk, where an open
// while the earlier store's files stay open takes the place of a power cut.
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
	for i := range operations {
		when := fmt.Sprintf("seed %d, operation %d", seed, i)
		switch r := random.IntN(100); {
		case r < 60:
			st := commit()
			err := commitStep(s, st)
			if applied := applyStep(model, st); (applied && err != nil) || (!applied && err != errCondition) {
				return restarts, fmt.Errorf("%s: a commit returned %v", when, err)
			}
		case r < 72:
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
		case r < 80:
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
		case r < 86:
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
				memory.dead = true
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
				dead := memory.dead
				memory.mu.Unlock()
				if dead && uncertain == nil {
					break
				}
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
			with := maps.Clone(model)
			if uncertain != nil {
				applyStep(with, *uncertain)
			}
			if !maps.Equal(found, model) && !maps.Equal(found, with) {
				return restarts, fmt.Errorf("%s: after a power cut that left [%s] the store holds %s and the model %s", when, description, short(found), short(model))
			}
			model = found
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
