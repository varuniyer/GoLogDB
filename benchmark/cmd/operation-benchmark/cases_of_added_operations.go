package main

import (
	"errors"
	"fmt"
	"strconv"
	"sync"

	"GoLogDB/client"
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
				if _, err := connection.Put([]byte(name(item)), value); err != nil {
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
	counter, has, err := thread.connection.Get([]byte(counterKey(tenant)))
	if err != nil {
		return err
	}
	n := int64(0)
	if has {
		if n, err = strconv.ParseInt(string(counter.Value), 10, 64); err != nil {
			return err
		}
	}
	_, err = thread.connection.Put([]byte(counterKey(tenant)), strconv.AppendInt(nil, n+1, 10))
	return err
}

func addOne(tenant int) []client.Effect {
	return []client.Effect{client.Add{Key: []byte(counterKey(tenant)), Amount: 1}}
}

func operationCases() []testCase {
	var testCases []testCase
	testCases = append(testCases,
		testCase{name: "rangescan", variant: "extended", operation: func(thread *benchmarkThread) error {
			tenant, item := thread.random.IntN(tenants-1), itemsPerTenant-rangeWidth/2
			n, err := countEntries(thread.connection.ScanRange([]byte(itemKey(tenant, item)), new([]byte(itemKey(tenant+1, rangeWidth/2))), client.ScanOptions{Limit: new(uint32(rangeWidth))}))
			if err == nil && n != rangeWidth {
				err = fmt.Errorf("the range scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "rangescan", variant: "plain", operation: func(thread *benchmarkThread) error {
			tenant, item := thread.random.IntN(tenants-1), itemsPerTenant-rangeWidth/2
			first, err := countEntries(thread.connection.Scan([]byte(tenantPrefix(tenant)), client.ScanOptions{Cursor: new([]byte(itemKey(tenant, item-1))), Limit: new(uint32(rangeWidth / 2))}))
			if err != nil {
				return err
			}
			second, err := countEntries(thread.connection.Scan([]byte(tenantPrefix(tenant+1)), client.ScanOptions{Limit: new(uint32(rangeWidth / 2))}))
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
			deleted, err := thread.connection.DeleteRange([]byte(prefix), new([]byte(upperBound(prefix))), new(uint32(rangeDeleteChunkSize)))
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
			for entry, err := range thread.connection.Scan([]byte(chunkPrefix(chunk)), client.ScanOptions{KeysOnly: true, Limit: new(uint32(rangeDeleteChunkSize))}) {
				if err != nil {
					return err
				}
				effects = append(effects, client.Delete{Key: entry.Key})
			}
			if len(effects) != rangeDeleteChunkSize {
				return fmt.Errorf("the scan found %d keys", len(effects))
			}
			_, ok, err := thread.connection.Transaction(nil, effects)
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
			_, ok, err := thread.connection.Transaction([]client.Condition{client.AtVersion{Key: []byte(key), Version: heldVersion}}, addOne(tenantOf(thread)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionversion", variant: "plain", begin: holdVersions, operation: func(thread *benchmarkThread) error {
			key, heldVersion := heldKey(thread)
			version, found, err := thread.connection.Version([]byte(key))
			if err != nil || !found || version != heldVersion {
				return fmt.Errorf("the version of %s differs: %v", key, err)
			}
			return plainCounter(thread, tenantOf(thread))
		}},
		testCase{name: "conditionvalue", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, ok, err := thread.connection.Transaction([]client.Condition{client.AtValue{Key: []byte(randomItem(thread)), Value: value}}, addOne(tenantOf(thread)))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionvalue", variant: "plain", operation: func(thread *benchmarkThread) error {
			entry, found, err := thread.connection.Get([]byte(randomItem(thread)))
			if err != nil || !found || string(entry.Value) != string(value) {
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
			_, ok, err := thread.connection.Transaction([]client.Condition{client.RangeCondition{Start: []byte(itemKey(tenant, item)), End: new([]byte(itemKey(tenant, item+rangeWidth))), Sequence: thread.since}}, addOne(tenant))
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "conditionrange", variant: "plain", begin: sinceNow, operation: func(thread *benchmarkThread) error {
			tenant, item := tenantOf(thread), 1+thread.random.IntN(itemsPerTenant-rangeWidth-1)
			changed := false
			n := 0
			for entry, err := range thread.connection.Scan([]byte(tenantPrefix(tenant)), client.ScanOptions{KeysOnly: true, Cursor: new([]byte(itemKey(tenant, item-1))), Limit: new(uint32(rangeWidth))}) {
				if err != nil {
					return err
				}
				n, changed = n+1, changed || entry.Version > thread.since
			}
			if changed || n != rangeWidth {
				return fmt.Errorf("the range changed: %d", n)
			}
			return plainCounter(thread, tenant)
		}},
	)

	testCases = append(testCases,
		testCase{name: "putprevious", variant: "extended", operation: func(thread *benchmarkThread) error {
			previous, err := thread.connection.PutReturningPrevious([]byte(randomItem(thread)), value)
			if err == nil && (previous.Entry == nil || len(previous.Entry.Value) != valueSize) {
				err = errors.New("the previous value is missing")
			}
			return err
		}},
		testCase{name: "putprevious", variant: "plain", operation: func(thread *benchmarkThread) error {
			key := []byte(randomItem(thread))
			entry, found, err := thread.connection.Get(key)
			if err != nil || !found || len(entry.Value) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			_, err = thread.connection.Put(key, value)
			return err
		}},
	)
	testCases = append(testCases,
		testCase{name: "deleteprevious", variant: "extended", setup: loadTemporaryKeys, operation: func(thread *benchmarkThread) error {
			i := thread.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			previous, err := thread.connection.DeleteReturningPrevious([]byte(temporaryKey(int(i))))
			if err == nil && (previous.Entry == nil || len(previous.Entry.Value) != valueSize) {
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
			entry, found, err := thread.connection.Get(key)
			if err != nil || !found || len(entry.Value) != valueSize {
				return fmt.Errorf("the previous value is missing: %v", err)
			}
			_, err = thread.connection.Delete(key)
			return err
		}},
		testCase{name: "sequence", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, err := thread.connection.Sequence()
			return err
		}},
	)
	return testCases
}
