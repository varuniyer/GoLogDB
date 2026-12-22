package main

import (
	"errors"
	"fmt"
	"strconv"
	"sync"

	"gologdb/benchmark/client"
)

const (
	rangeDeleteChunks    = 10_000
	rangeDeleteChunkSize = 10
	rangeWidth           = 100
)

func chunkPrefix(chunk int) string { return fmt.Sprintf("scratch/range/%05d/", chunk) }

// loadScratchKeys puts the scratch keys that the delete cases remove.
func loadScratchKeys(e *env) error { return loadScratch(e, scratchKeys, scratchKey) }

// loadScratch puts count keys that name gives, from 32 connections, and resets the counter that the cases share.
func loadScratch(e *env, count int, name func(int) string) error {
	e.scratchNext.Store(0)
	var wg sync.WaitGroup
	var first error
	var mutex sync.Mutex
	var idx int
	for t := 0; t < 32; t++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := e.dialGologdb()
			defer c.Close()
			for {
				mutex.Lock()
				i := idx
				idx++
				mutex.Unlock()
				if i >= count {
					return
				}
				if err := c.Put([]byte(name(i)), value); err != nil {
					mutex.Lock()
					first = err
					mutex.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	return first
}

// plainCounter adds one to a tenant's counter the way a client without a batch does, which gives up the atomicity.
func plainCounter(w *worker, tenant int) error {
	_, _, c, has, err := w.g.Get([]byte(counterKey(tenant)), 0, 0)
	if err != nil {
		return err
	}
	n := int64(0)
	if has {
		if n, err = strconv.ParseInt(string(c), 10, 64); err != nil {
			return err
		}
	}
	return w.g.Put([]byte(counterKey(tenant)), strconv.AppendInt(nil, n+1, 10))
}

func addOne(tenant int) []client.Effect {
	return []client.Effect{{Type: 2, Key: []byte(counterKey(tenant)), Amount: 1}}
}

func operationCases() []testCase {
	var cs []testCase
	cs = append(cs,
		testCase{name: "rangescan", variant: "extended", operation: func(w *worker) error {
			t, i := w.rng.IntN(tenants-1), itemsPerTenant-rangeWidth/2
			_, _, n, err := w.g.RangeScan([]byte(itemKey(t, i)), []byte(itemKey(t+1, rangeWidth/2)), 0, nil, rangeWidth, func([]byte, uint64, []byte) {})
			if err == nil && n != rangeWidth {
				err = fmt.Errorf("the range scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "rangescan", variant: "plain", operation: func(w *worker) error {
			t, i := w.rng.IntN(tenants-1), itemsPerTenant-rangeWidth/2
			_, _, first, err := w.g.Scan([]byte(tenantPrefix(t)), client.FlagResume, []byte(itemKey(t, i-1)), rangeWidth/2, func([]byte, uint64, []byte) {})
			if err != nil {
				return err
			}
			_, _, second, err := w.g.Scan([]byte(tenantPrefix(t+1)), 0, nil, rangeWidth/2, func([]byte, uint64, []byte) {})
			if err == nil && first+second != rangeWidth {
				err = fmt.Errorf("the scans returned %d entries", first+second)
			}
			return err
		}},
	)

	loadChunks := func(e *env) error {
		return loadScratch(e, rangeDeleteChunks*rangeDeleteChunkSize, func(i int) string {
			return fmt.Sprintf("%s%02d", chunkPrefix(i/rangeDeleteChunkSize), i%rangeDeleteChunkSize)
		})
	}
	cs = append(cs,
		testCase{name: "rangedelete", variant: "extended", setup: loadChunks, operation: func(w *worker) error {
			c := int(w.scratchNext.Add(1) - 1)
			if c >= rangeDeleteChunks {
				return errDone
			}
			p := chunkPrefix(c)
			deleted, _, err := w.g.RangeDelete([]byte(p), []byte(upperBound(p)), rangeDeleteChunkSize)
			if err == nil && deleted != rangeDeleteChunkSize {
				err = fmt.Errorf("the range delete removed %d keys", deleted)
			}
			return err
		}},
		testCase{name: "rangedelete", variant: "plain", setup: loadChunks, operation: func(w *worker) error {
			c := int(w.scratchNext.Add(1) - 1)
			if c >= rangeDeleteChunks {
				return errDone
			}
			var effects []client.Effect
			if _, _, _, err := w.g.Scan([]byte(chunkPrefix(c)), client.FlagKeysOnly, nil, rangeDeleteChunkSize, func(key []byte, _ uint64, _ []byte) {
				effects = append(effects, client.Effect{Type: 1, Key: append([]byte(nil), key...)})
			}); err != nil {
				return err
			}
			if len(effects) != rangeDeleteChunkSize {
				return fmt.Errorf("the scan found %d keys", len(effects))
			}
			ok, err := w.g.Transaction(nil, effects)
			if err == nil && !ok {
				err = errors.New("the batch was refused")
			}
			return err
		}},
	)

	tenantOf := func(w *worker) int { return w.rng.IntN(tenants) }
	// Each condition case adds one to a counter, and the counters lie outside the keys that its condition names.
	cs = append(cs,
		testCase{name: "conditionversion", variant: "extended", begin: holdVersions, operation: func(w *worker) error {
			k, v := heldKey(w)
			ok, err := w.g.Transaction([]client.Condition{{Key: []byte(k), Version: v}}, addOne(tenantOf(w)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionversion", variant: "plain", begin: holdVersions, operation: func(w *worker) error {
			k, v := heldKey(w)
			found, version, _, _, err := w.g.Get([]byte(k), client.FlagKeysOnly, 0)
			if err != nil || !found || version != v {
				return fmt.Errorf("the version of %s differs: %v", k, err)
			}
			return plainCounter(w, tenantOf(w))
		}},
		testCase{name: "conditionvalue", variant: "extended", operation: func(w *worker) error {
			ok, err := w.g.Transaction([]client.Condition{{Key: []byte(randomItem(w)), OnValue: true, Value: value}}, addOne(tenantOf(w)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionvalue", variant: "plain", operation: func(w *worker) error {
			found, _, v, _, err := w.g.Get([]byte(randomItem(w)), 0, 0)
			if err != nil || !found || string(v) != string(value) {
				return fmt.Errorf("the value differs: %v", err)
			}
			return plainCounter(w, tenantOf(w))
		}},
	)
	sinceNow := func(w *worker) (err error) {
		w.since, err = w.g.Sequence()
		return err
	}
	cs = append(cs,
		testCase{name: "conditionrange", variant: "extended", begin: sinceNow, operation: func(w *worker) error {
			t, i := tenantOf(w), 1+w.rng.IntN(itemsPerTenant-rangeWidth-1)
			ok, err := w.g.Transaction([]client.Condition{{Key: []byte(itemKey(t, i)), End: []byte(itemKey(t, i+rangeWidth)), OnRange: true, Since: w.since}}, addOne(t))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionrange", variant: "plain", begin: sinceNow, operation: func(w *worker) error {
			t, i := tenantOf(w), 1+w.rng.IntN(itemsPerTenant-rangeWidth-1)
			changed := false
			_, _, n, err := w.g.Scan([]byte(tenantPrefix(t)), client.FlagKeysOnly|client.FlagResume, []byte(itemKey(t, i-1)), rangeWidth, func(_ []byte, version uint64, _ []byte) {
				changed = changed || version > w.since
			})
			if err != nil || changed || n != rangeWidth {
				return fmt.Errorf("the range changed or the scan failed: %d %v", n, err)
			}
			return plainCounter(w, t)
		}},
	)

	cs = append(cs,
		testCase{name: "putprevious", variant: "extended", operation: func(w *worker) error {
			_, p, err := w.g.PutReturningPrevious([]byte(randomItem(w)), value)
			if err == nil && (!p.Held || len(p.Value) != valueSize) {
				err = errors.New("the previous value is missing")
			}
			return err
		}},
		testCase{name: "putprevious", variant: "plain", operation: func(w *worker) error {
			k := []byte(randomItem(w))
			found, _, v, _, err := w.g.Get(k, 0, 0)
			if err != nil || !found || len(v) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			return w.g.Put(k, value)
		}},
	)
	cs = append(cs,
		testCase{name: "deleteprevious", variant: "extended", setup: loadScratchKeys, operation: func(w *worker) error {
			i := w.scratchNext.Add(1) - 1
			if i >= scratchKeys {
				return errDone
			}
			_, p, err := w.g.DeleteReturningPrevious([]byte(scratchKey(int(i))))
			if err == nil && (!p.Held || len(p.Value) != valueSize) {
				err = errors.New("the previous value is missing")
			}
			return err
		}},
		testCase{name: "deleteprevious", variant: "plain", setup: loadScratchKeys, operation: func(w *worker) error {
			i := w.scratchNext.Add(1) - 1
			if i >= scratchKeys {
				return errDone
			}
			k := []byte(scratchKey(int(i)))
			found, _, v, _, err := w.g.Get(k, 0, 0)
			if err != nil || !found || len(v) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			return w.g.Delete(k)
		}},
		testCase{name: "sequence", variant: "extended", operation: func(w *worker) error {
			_, err := w.g.Sequence()
			return err
		}},
	)
	return cs
}
