package main

import (
	"errors"
	"fmt"
	"strconv"
	"sync"

	"GoLogDB/benchmark/client"
)

const (
	rangeDeleteChunks    = 10_000
	rangeDeleteChunkSize = 10
	rangeWidth           = 100
)

func chunkPrefix(chunk int) string { return fmt.Sprintf("temporary/range/%05d/", chunk) }

// loadTemporaryKeys puts the temporary keys that the delete cases remove.
func loadTemporaryKeys(run *benchmarkRun) error {
	return loadNamedTemporaryKeys(run, temporaryKeyCount, temporaryKey)
}

// loadNamedTemporaryKeys puts count keys that name gives, from 32 connections, and resets the counter that the cases share.
func loadNamedTemporaryKeys(run *benchmarkRun, count int, name func(int) string) error {
	run.nextTemporaryKey.Store(0)
	var threadsDone sync.WaitGroup
	var first error
	var mutex sync.Mutex
	var itemNumber int
	for loader := 0; loader < 32; loader++ {
		threadsDone.Add(1)
		go func() {
			defer threadsDone.Done()
			connection := run.dialGologdb()
			defer connection.Close()
			for {
				mutex.Lock()
				item := itemNumber
				itemNumber++
				mutex.Unlock()
				if item >= count {
					return
				}
				if err := connection.Put([]byte(name(item)), value); err != nil {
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
func plainCounter(thread *benchmarkThread, tenant int) error {
	_, _, counterText, has, err := thread.connection.Get([]byte(counterKey(tenant)), 0, 0)
	if err != nil {
		return err
	}
	n := int64(0)
	if has {
		if n, err = strconv.ParseInt(string(counterText), 10, 64); err != nil {
			return err
		}
	}
	return thread.connection.Put([]byte(counterKey(tenant)), strconv.AppendInt(nil, n+1, 10))
}

func addOne(tenant int) []client.Effect {
	return []client.Effect{{Type: 2, Key: []byte(counterKey(tenant)), Amount: 1}}
}

func operationCases() []testCase {
	var testCases []testCase
	testCases = append(testCases,
		testCase{name: "rangescan", variant: "extended", operation: func(thread *benchmarkThread) error {
			tenant, item := thread.random.IntN(tenants-1), itemsPerTenant-rangeWidth/2
			_, _, n, err := thread.connection.RangeScan([]byte(itemKey(tenant, item)), []byte(itemKey(tenant+1, rangeWidth/2)), 0, nil, rangeWidth, func([]byte, uint64, []byte) {})
			if err == nil && n != rangeWidth {
				err = fmt.Errorf("the range scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "rangescan", variant: "plain", operation: func(thread *benchmarkThread) error {
			tenant, item := thread.random.IntN(tenants-1), itemsPerTenant-rangeWidth/2
			_, _, first, err := thread.connection.Scan([]byte(tenantPrefix(tenant)), client.FlagResume, []byte(itemKey(tenant, item-1)), rangeWidth/2, func([]byte, uint64, []byte) {})
			if err != nil {
				return err
			}
			_, _, second, err := thread.connection.Scan([]byte(tenantPrefix(tenant+1)), 0, nil, rangeWidth/2, func([]byte, uint64, []byte) {})
			if err == nil && first+second != rangeWidth {
				err = fmt.Errorf("the scans returned %d entries", first+second)
			}
			return err
		}},
	)

	loadChunks := func(run *benchmarkRun) error {
		return loadNamedTemporaryKeys(run, rangeDeleteChunks*rangeDeleteChunkSize, func(item int) string {
			return fmt.Sprintf("%s%02d", chunkPrefix(item/rangeDeleteChunkSize), item%rangeDeleteChunkSize)
		})
	}
	testCases = append(testCases,
		testCase{name: "rangedelete", variant: "extended", setup: loadChunks, operation: func(thread *benchmarkThread) error {
			chunk := int(thread.nextTemporaryKey.Add(1) - 1)
			if chunk >= rangeDeleteChunks {
				return errDone
			}
			prefix := chunkPrefix(chunk)
			deleted, _, err := thread.connection.RangeDelete([]byte(prefix), []byte(upperBound(prefix)), rangeDeleteChunkSize)
			if err == nil && deleted != rangeDeleteChunkSize {
				err = fmt.Errorf("the range delete removed %d keys", deleted)
			}
			return err
		}},
		testCase{name: "rangedelete", variant: "plain", setup: loadChunks, operation: func(thread *benchmarkThread) error {
			chunk := int(thread.nextTemporaryKey.Add(1) - 1)
			if chunk >= rangeDeleteChunks {
				return errDone
			}
			var effects []client.Effect
			if _, _, _, err := thread.connection.Scan([]byte(chunkPrefix(chunk)), client.FlagKeysOnly, nil, rangeDeleteChunkSize, func(key []byte, _ uint64, _ []byte) {
				effects = append(effects, client.Effect{Type: 1, Key: append([]byte(nil), key...)})
			}); err != nil {
				return err
			}
			if len(effects) != rangeDeleteChunkSize {
				return fmt.Errorf("the scan found %d keys", len(effects))
			}
			ok, err := thread.connection.Transaction(nil, effects)
			if err == nil && !ok {
				err = errors.New("the batch was refused")
			}
			return err
		}},
	)

	tenantOf := func(thread *benchmarkThread) int { return thread.random.IntN(tenants) }
	// Each condition case adds one to a counter, and the counters lie outside the keys that its condition names.
	testCases = append(testCases,
		testCase{name: "conditionversion", variant: "extended", begin: holdVersions, operation: func(thread *benchmarkThread) error {
			key, heldVersion := heldKey(thread)
			ok, err := thread.connection.Transaction([]client.Condition{{Key: []byte(key), Version: heldVersion}}, addOne(tenantOf(thread)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionversion", variant: "plain", begin: holdVersions, operation: func(thread *benchmarkThread) error {
			key, heldVersion := heldKey(thread)
			found, version, _, _, err := thread.connection.Get([]byte(key), client.FlagKeysOnly, 0)
			if err != nil || !found || version != heldVersion {
				return fmt.Errorf("the version of %s differs: %v", key, err)
			}
			return plainCounter(thread, tenantOf(thread))
		}},
		testCase{name: "conditionvalue", variant: "extended", operation: func(thread *benchmarkThread) error {
			ok, err := thread.connection.Transaction([]client.Condition{{Key: []byte(randomItem(thread)), OnValue: true, Value: value}}, addOne(tenantOf(thread)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionvalue", variant: "plain", operation: func(thread *benchmarkThread) error {
			found, _, readValue, _, err := thread.connection.Get([]byte(randomItem(thread)), 0, 0)
			if err != nil || !found || string(readValue) != string(value) {
				return fmt.Errorf("the value differs: %v", err)
			}
			return plainCounter(thread, tenantOf(thread))
		}},
	)
	sinceNow := func(thread *benchmarkThread) (err error) {
		thread.since, err = thread.connection.Sequence()
		return err
	}
	testCases = append(testCases,
		testCase{name: "conditionrange", variant: "extended", begin: sinceNow, operation: func(thread *benchmarkThread) error {
			tenant, item := tenantOf(thread), 1+thread.random.IntN(itemsPerTenant-rangeWidth-1)
			ok, err := thread.connection.Transaction([]client.Condition{{Key: []byte(itemKey(tenant, item)), End: []byte(itemKey(tenant, item+rangeWidth)), OnRange: true, Since: thread.since}}, addOne(tenant))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionrange", variant: "plain", begin: sinceNow, operation: func(thread *benchmarkThread) error {
			tenant, item := tenantOf(thread), 1+thread.random.IntN(itemsPerTenant-rangeWidth-1)
			changed := false
			_, _, n, err := thread.connection.Scan([]byte(tenantPrefix(tenant)), client.FlagKeysOnly|client.FlagResume, []byte(itemKey(tenant, item-1)), rangeWidth, func(_ []byte, version uint64, _ []byte) {
				changed = changed || version > thread.since
			})
			if err != nil || changed || n != rangeWidth {
				return fmt.Errorf("the range changed or the scan failed: %d %v", n, err)
			}
			return plainCounter(thread, tenant)
		}},
	)

	testCases = append(testCases,
		testCase{name: "putprevious", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, previous, err := thread.connection.PutReturningPrevious([]byte(randomItem(thread)), value)
			if err == nil && (!previous.Held || len(previous.Value) != valueSize) {
				err = errors.New("the previous value is missing")
			}
			return err
		}},
		testCase{name: "putprevious", variant: "plain", operation: func(thread *benchmarkThread) error {
			key := []byte(randomItem(thread))
			found, _, readValue, _, err := thread.connection.Get(key, 0, 0)
			if err != nil || !found || len(readValue) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			return thread.connection.Put(key, value)
		}},
	)
	testCases = append(testCases,
		testCase{name: "deleteprevious", variant: "extended", setup: loadTemporaryKeys, operation: func(thread *benchmarkThread) error {
			i := thread.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			_, previous, err := thread.connection.DeleteReturningPrevious([]byte(temporaryKey(int(i))))
			if err == nil && (!previous.Held || len(previous.Value) != valueSize) {
				err = errors.New("the previous value is missing")
			}
			return err
		}},
		testCase{name: "deleteprevious", variant: "plain", setup: loadTemporaryKeys, operation: func(thread *benchmarkThread) error {
			i := thread.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			key := []byte(temporaryKey(int(i)))
			found, _, readValue, _, err := thread.connection.Get(key, 0, 0)
			if err != nil || !found || len(readValue) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			return thread.connection.Delete(key)
		}},
		testCase{name: "sequence", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, err := thread.connection.Sequence()
			return err
		}},
	)
	return testCases
}
