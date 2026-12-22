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

func chunkPrefix(chunk int) string { return fmt.Sprintf("temporary/range/%05d/", chunk) }

// loadTemporaryKeys puts the temporary keys that the delete cases remove.
func loadTemporaryKeys(e *benchmarkRun) error {
	return loadNamedTemporaryKeys(e, temporaryKeyCount, temporaryKey)
}

// loadNamedTemporaryKeys puts count keys that name gives, from 32 connections, and resets the counter that the cases share.
func loadNamedTemporaryKeys(e *benchmarkRun, count int, name func(int) string) error {
	e.nextTemporaryKey.Store(0)
	var threadsDone sync.WaitGroup
	var first error
	var mutex sync.Mutex
	var itemNumber int
	for t := 0; t < 32; t++ {
		threadsDone.Add(1)
		go func() {
			defer threadsDone.Done()
			c := e.dialGologdb()
			defer c.Close()
			for {
				mutex.Lock()
				i := itemNumber
				itemNumber++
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
	threadsDone.Wait()
	return first
}

// plainCounter adds one to a tenant's counter the way a client without a batch does, which gives up the atomicity.
func plainCounter(w *benchmarkThread, tenant int) error {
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
	var testCases []testCase
	testCases = append(testCases,
		testCase{name: "rangescan", variant: "extended", operation: func(w *benchmarkThread) error {
			t, i := w.random.IntN(tenants-1), itemsPerTenant-rangeWidth/2
			_, _, n, err := w.g.RangeScan([]byte(itemKey(t, i)), []byte(itemKey(t+1, rangeWidth/2)), 0, nil, rangeWidth, func([]byte, uint64, []byte) {})
			if err == nil && n != rangeWidth {
				err = fmt.Errorf("the range scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "rangescan", variant: "plain", operation: func(w *benchmarkThread) error {
			t, i := w.random.IntN(tenants-1), itemsPerTenant-rangeWidth/2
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

	loadChunks := func(e *benchmarkRun) error {
		return loadNamedTemporaryKeys(e, rangeDeleteChunks*rangeDeleteChunkSize, func(i int) string {
			return fmt.Sprintf("%s%02d", chunkPrefix(i/rangeDeleteChunkSize), i%rangeDeleteChunkSize)
		})
	}
	testCases = append(testCases,
		testCase{name: "rangedelete", variant: "extended", setup: loadChunks, operation: func(w *benchmarkThread) error {
			c := int(w.nextTemporaryKey.Add(1) - 1)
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
		testCase{name: "rangedelete", variant: "plain", setup: loadChunks, operation: func(w *benchmarkThread) error {
			c := int(w.nextTemporaryKey.Add(1) - 1)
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

	tenantOf := func(w *benchmarkThread) int { return w.random.IntN(tenants) }
	// Each condition case adds one to a counter, and the counters lie outside the keys that its condition names.
	testCases = append(testCases,
		testCase{name: "conditionversion", variant: "extended", begin: holdVersions, operation: func(w *benchmarkThread) error {
			k, v := heldKey(w)
			ok, err := w.g.Transaction([]client.Condition{{Key: []byte(k), Version: v}}, addOne(tenantOf(w)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionversion", variant: "plain", begin: holdVersions, operation: func(w *benchmarkThread) error {
			k, v := heldKey(w)
			found, version, _, _, err := w.g.Get([]byte(k), client.FlagKeysOnly, 0)
			if err != nil || !found || version != v {
				return fmt.Errorf("the version of %s differs: %v", k, err)
			}
			return plainCounter(w, tenantOf(w))
		}},
		testCase{name: "conditionvalue", variant: "extended", operation: func(w *benchmarkThread) error {
			ok, err := w.g.Transaction([]client.Condition{{Key: []byte(randomItem(w)), OnValue: true, Value: value}}, addOne(tenantOf(w)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionvalue", variant: "plain", operation: func(w *benchmarkThread) error {
			found, _, v, _, err := w.g.Get([]byte(randomItem(w)), 0, 0)
			if err != nil || !found || string(v) != string(value) {
				return fmt.Errorf("the value differs: %v", err)
			}
			return plainCounter(w, tenantOf(w))
		}},
	)
	sinceNow := func(w *benchmarkThread) (err error) {
		w.since, err = w.g.Sequence()
		return err
	}
	testCases = append(testCases,
		testCase{name: "conditionrange", variant: "extended", begin: sinceNow, operation: func(w *benchmarkThread) error {
			t, i := tenantOf(w), 1+w.random.IntN(itemsPerTenant-rangeWidth-1)
			ok, err := w.g.Transaction([]client.Condition{{Key: []byte(itemKey(t, i)), End: []byte(itemKey(t, i+rangeWidth)), OnRange: true, Since: w.since}}, addOne(t))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionrange", variant: "plain", begin: sinceNow, operation: func(w *benchmarkThread) error {
			t, i := tenantOf(w), 1+w.random.IntN(itemsPerTenant-rangeWidth-1)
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

	testCases = append(testCases,
		testCase{name: "putprevious", variant: "extended", operation: func(w *benchmarkThread) error {
			_, p, err := w.g.PutReturningPrevious([]byte(randomItem(w)), value)
			if err == nil && (!p.Held || len(p.Value) != valueSize) {
				err = errors.New("the previous value is missing")
			}
			return err
		}},
		testCase{name: "putprevious", variant: "plain", operation: func(w *benchmarkThread) error {
			k := []byte(randomItem(w))
			found, _, v, _, err := w.g.Get(k, 0, 0)
			if err != nil || !found || len(v) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			return w.g.Put(k, value)
		}},
	)
	testCases = append(testCases,
		testCase{name: "deleteprevious", variant: "extended", setup: loadTemporaryKeys, operation: func(w *benchmarkThread) error {
			i := w.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			_, p, err := w.g.DeleteReturningPrevious([]byte(temporaryKey(int(i))))
			if err == nil && (!p.Held || len(p.Value) != valueSize) {
				err = errors.New("the previous value is missing")
			}
			return err
		}},
		testCase{name: "deleteprevious", variant: "plain", setup: loadTemporaryKeys, operation: func(w *benchmarkThread) error {
			i := w.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			k := []byte(temporaryKey(int(i)))
			found, _, v, _, err := w.g.Get(k, 0, 0)
			if err != nil || !found || len(v) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			return w.g.Delete(k)
		}},
		testCase{name: "sequence", variant: "extended", operation: func(w *benchmarkThread) error {
			_, err := w.g.Sequence()
			return err
		}},
	)
	return testCases
}
