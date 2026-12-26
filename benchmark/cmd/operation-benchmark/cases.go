package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"time"

	"GoLogDB/client"
)

func cases() []testCase {
	var testCases []testCase
	testCases = append(testCases,
		testCase{name: "get", variant: "plain", operation: func(thread *benchmarkThread) error {
			entry, found, err := thread.connection.Get([]byte(randomItem(thread)))
			if err == nil && (!found || len(entry.Value) != valueSize) {
				err = errors.New("get returned no value")
			}
			return err
		}},
	)

	multiGetKeys := func(thread *benchmarkThread) []string {
		keys := make([]string, 20)
		for i := range keys {
			if i%4 == 3 {
				keys[i] = itemKey(thread.random.IntN(tenants), itemsPerTenant+thread.random.IntN(1000))
			} else {
				keys[i] = randomItem(thread)
			}
		}
		return keys
	}
	testCases = append(testCases,
		testCase{name: "multiget", variant: "extended", operation: func(thread *benchmarkThread) error {
			keys := multiGetKeys(thread)
			values := make([][]byte, len(keys))
			for i, key := range keys {
				values[i] = []byte(key)
			}
			present := 0
			entries, err := thread.connection.MultiGet(values)
			for _, entry := range entries {
				if entry != nil {
					present++
				}
			}
			if err == nil && (len(entries) != 20 || present != 15) {
				err = fmt.Errorf("multi-get answered %d keys and found %d", len(entries), present)
			}
			return err
		}},
		testCase{name: "multiget", variant: "plain", operation: func(thread *benchmarkThread) error {
			present := 0
			for _, key := range multiGetKeys(thread) {
				_, found, err := thread.connection.Get([]byte(key))
				if err != nil {
					return err
				}
				if found {
					present++
				}
			}
			if present != 15 {
				return fmt.Errorf("the query found %d keys", present)
			}
			return nil
		}},
	)

	testCases = append(testCases,
		testCase{name: "put", variant: "plain", operation: func(thread *benchmarkThread) error {
			_, err := thread.connection.Put([]byte(randomItem(thread)), value)
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "delete", variant: "plain", setup: loadTemporaryKeys, operation: func(thread *benchmarkThread) error {
			i := thread.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			_, err := thread.connection.Delete([]byte(temporaryKey(int(i))))
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "exists", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, found, err := thread.connection.Version([]byte(randomItem(thread)))
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
		testCase{name: "exists", variant: "plain", operation: func(thread *benchmarkThread) error {
			_, found, err := thread.connection.Get([]byte(randomItem(thread)))
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "listkeys", variant: "extended", operation: func(thread *benchmarkThread) error {
			n, err := countEntries(thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.ScanOptions{KeysOnly: true, Limit: new(uint32(100))}))
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "listkeys", variant: "plain", operation: func(thread *benchmarkThread) error {
			n, err := countEntries(thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.ScanOptions{Limit: new(uint32(100))}))
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "limit", variant: "extended", operation: func(thread *benchmarkThread) error {
			n, err := countEntries(thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.ScanOptions{Limit: new(uint32(10))}))
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "limit", variant: "plain", operation: func(thread *benchmarkThread) error {
			return scanAllEntries(thread)
		}},
	)

	testCases = append(testCases,
		testCase{name: "reverse", variant: "extended", operation: func(thread *benchmarkThread) error {
			n, err := countEntries(thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.ScanOptions{Reverse: true, Limit: new(uint32(10))}))
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "reverse", variant: "plain", operation: func(thread *benchmarkThread) error {
			return scanAllEntries(thread)
		}},
	)

	testCases = append(testCases,
		testCase{name: "cursor", variant: "extended", operation: func(thread *benchmarkThread) error {
			tenant := thread.random.IntN(tenants)
			n, err := countEntries(thread.connection.Scan([]byte(tenantPrefix(tenant)), client.ScanOptions{Cursor: new([]byte(itemKey(tenant, 2499))), Limit: new(uint32(100))}))
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "cursor", variant: "plain", operation: func(thread *benchmarkThread) error {
			tenant := thread.random.IntN(tenants)
			n, err := countEntries(thread.connection.Scan([]byte(tenantPrefix(tenant)), client.ScanOptions{Limit: new(uint32(2600))}))
			if err == nil && n != 2600 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "count", variant: "extended", operation: func(thread *benchmarkThread) error {
			n, err := thread.connection.Count([]byte(randomTenantPrefix(thread)))
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
		testCase{name: "count", variant: "plain", operation: func(thread *benchmarkThread) error {
			n, err := countEntries(thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.ScanOptions{KeysOnly: true}))
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "groupcount", variant: "extended", operation: func(thread *benchmarkThread) error {
			groups, err := thread.connection.CountByDelimiter([]byte("tenant/"), '/')
			if err == nil && len(groups) != tenants {
				err = fmt.Errorf("the query returned %d groups", len(groups))
			}
			return err
		}},
		testCase{name: "groupcount", variant: "plain", operation: func(thread *benchmarkThread) error {
			groups := map[string]int{}
			for entry, err := range thread.connection.Scan([]byte("tenant/"), client.ScanOptions{KeysOnly: true}) {
				if err != nil {
					return err
				}
				groups[string(entry.Key[:11])]++
			}
			if len(groups) != tenants {
				return fmt.Errorf("the scan found %d groups", len(groups))
			}
			return nil
		}},
	)

	testCases = append(testCases,
		testCase{name: "condget", variant: "extended", begin: holdVersions, operation: func(thread *benchmarkThread) error {
			key, heldVersion := heldKey(thread)
			entry, found, err := thread.connection.GetIfVersionDiffers([]byte(key), heldVersion)
			if err == nil && (!found || entry.HasValue) {
				err = errors.New("the key changed or the value came back")
			}
			return err
		}},
		testCase{name: "condget", variant: "plain", begin: holdVersions, operation: func(thread *benchmarkThread) error {
			key, _ := heldKey(thread)
			_, found, err := thread.connection.Get([]byte(key))
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "batch", variant: "extended", operation: func(thread *benchmarkThread) error {
			tenant := thread.random.IntN(tenants)
			key := itemKey(tenant, thread.random.IntN(itemsPerTenant))
			heldVersion, found, err := thread.connection.Version([]byte(key))
			if err != nil || !found {
				return fmt.Errorf("the get of %s failed: %v", key, err)
			}
			_, ok, err := thread.connection.Transaction([]client.Condition{client.AtVersion{Key: []byte(key), Version: heldVersion}},
				[]client.Effect{client.Put{Key: []byte(key), Value: value}, client.Add{Key: []byte(counterKey(tenant)), Amount: 1}})
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "batch", variant: "plain", operation: func(thread *benchmarkThread) error {
			tenant := thread.random.IntN(tenants)
			key := itemKey(tenant, thread.random.IntN(itemsPerTenant))
			_, found, err := thread.connection.Get([]byte(key))
			if err != nil || !found {
				return fmt.Errorf("the get of %s failed: %v", key, err)
			}
			if _, err := thread.connection.Put([]byte(key), value); err != nil {
				return err
			}
			return plainCounter(thread, tenant)
		}},
	)

	testCases = append(testCases,
		testCase{name: "lease", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, err := thread.connection.Lease([]byte(leaseKey(thread.random.IntN(leaseKeys))), thread.owner, 5000)
			return err
		}},
		testCase{name: "lease", variant: "plain", operation: func(thread *benchmarkThread) error {
			key := []byte(leaseKey(thread.random.IntN(leaseKeys)))
			entry, found, err := thread.connection.Get(key)
			if err != nil {
				return err
			}
			now := time.Now().UnixNano()
			if found && len(entry.Value) >= 8 && int64(binary.BigEndian.Uint64(entry.Value)) > now && !bytes.Equal(entry.Value[8:], thread.owner) {
				return nil
			}
			_, err = thread.connection.Put(key, append(binary.BigEndian.AppendUint64(nil, uint64(now+5_000_000_000)), thread.owner...))
			return err
		}},
	)
	testCases = append(testCases, operationCases()...)
	return testCases
}

// countEntries reads a scan to its end and returns the number of its entries.
func countEntries(entries iter.Seq2[client.Entry, error]) (int, error) {
	n := 0
	for _, err := range entries {
		if err != nil {
			return 0, err
		}
		n++
	}
	return n, nil
}

func scanAllEntries(thread *benchmarkThread) error {
	n, err := countEntries(thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.ScanOptions{}))
	if err == nil && n != itemsPerTenant {
		err = fmt.Errorf("the scan found %d entries", n)
	}
	return err
}

func randomTenantPrefix(thread *benchmarkThread) string {
	return tenantPrefix(thread.random.IntN(tenants))
}

func holdVersions(thread *benchmarkThread) error {
	for i := 0; i < 100; i++ {
		key := randomItem(thread)
		heldVersion, found, err := thread.connection.Version([]byte(key))
		if err != nil || !found {
			return fmt.Errorf("the version of %s could not be read: %v", key, err)
		}
		thread.versionsOfKeys[key] = heldVersion
	}
	return nil
}

// heldKey returns a random key of the benchmark thread's versions of keys with its version.
func heldKey(thread *benchmarkThread) (string, uint64) {
	n := thread.random.IntN(len(thread.versionsOfKeys))
	for key, heldVersion := range thread.versionsOfKeys {
		if n == 0 {
			return key, heldVersion
		}
		n--
	}
	return "", 0
}
