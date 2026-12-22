package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"gologdb/benchmark/client"
)

func cases() []testCase {
	var testCases []testCase
	testCases = append(testCases,
		testCase{name: "get", variant: "plain", operation: func(thread *benchmarkThread) error {
			found, _, readValue, _, err := thread.connection.Get([]byte(randomItem(thread)), 0, 0)
			if err == nil && (!found || len(readValue) != valueSize) {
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
			n, err := thread.connection.MultiGet(values, func(int, uint64, []byte) { present++ })
			if err == nil && (n != 20 || present != 15) {
				err = fmt.Errorf("multi-get answered %d keys and found %d", n, present)
			}
			return err
		}},
		testCase{name: "multiget", variant: "plain", operation: func(thread *benchmarkThread) error {
			present := 0
			for _, key := range multiGetKeys(thread) {
				found, _, _, _, err := thread.connection.Get([]byte(key), 0, 0)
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
		testCase{name: "put", variant: "plain", operation: func(thread *benchmarkThread) error { return thread.connection.Put([]byte(randomItem(thread)), value) }},
	)

	testCases = append(testCases,
		testCase{name: "delete", variant: "plain", setup: loadTemporaryKeys, operation: func(thread *benchmarkThread) error {
			i := thread.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			return thread.connection.Delete([]byte(temporaryKey(int(i))))
		}},
	)

	testCases = append(testCases,
		testCase{name: "exists", variant: "extended", operation: func(thread *benchmarkThread) error {
			found, _, _, _, err := thread.connection.Get([]byte(randomItem(thread)), client.FlagKeysOnly, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
		testCase{name: "exists", variant: "plain", operation: func(thread *benchmarkThread) error {
			found, _, _, _, err := thread.connection.Get([]byte(randomItem(thread)), 0, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "listkeys", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, _, n, err := thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.FlagKeysOnly, nil, 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "listkeys", variant: "plain", operation: func(thread *benchmarkThread) error {
			_, _, n, err := thread.connection.Scan([]byte(randomTenantPrefix(thread)), 0, nil, 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "limit", variant: "extended", operation: func(thread *benchmarkThread) error {
			_, _, n, err := thread.connection.Scan([]byte(randomTenantPrefix(thread)), 0, nil, 10, func([]byte, uint64, []byte) {})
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
			_, _, n, err := thread.connection.Scan([]byte(randomTenantPrefix(thread)), client.FlagReverse, nil, 10, func([]byte, uint64, []byte) {})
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
			_, _, n, err := thread.connection.Scan([]byte(tenantPrefix(tenant)), client.FlagResume, []byte(itemKey(tenant, 2499)), 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "cursor", variant: "plain", operation: func(thread *benchmarkThread) error {
			tenant := thread.random.IntN(tenants)
			_, _, n, err := thread.connection.Scan([]byte(tenantPrefix(tenant)), 0, nil, 2600, func([]byte, uint64, []byte) {})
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
			n, err := scanPages(thread, []byte(randomTenantPrefix(thread)), client.FlagKeysOnly, func([]byte) {})
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "groupcount", variant: "extended", operation: func(thread *benchmarkThread) error {
			n, err := thread.connection.CountByDelimiter([]byte("tenant/"), '/')
			if err == nil && n != tenants {
				err = fmt.Errorf("the query returned %d groups", n)
			}
			return err
		}},
		testCase{name: "groupcount", variant: "plain", operation: func(thread *benchmarkThread) error {
			groups := map[string]int{}
			if _, err := scanPages(thread, []byte("tenant/"), client.FlagKeysOnly, func(key []byte) { groups[string(key[:11])]++ }); err != nil {
				return err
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
			found, _, _, hasValue, err := thread.connection.Get([]byte(key), 0, heldVersion)
			if err == nil && (!found || hasValue) {
				err = errors.New("the key changed or the value came back")
			}
			return err
		}},
		testCase{name: "condget", variant: "plain", begin: holdVersions, operation: func(thread *benchmarkThread) error {
			key, _ := heldKey(thread)
			found, _, _, _, err := thread.connection.Get([]byte(key), 0, 0)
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
			found, heldVersion, _, _, err := thread.connection.Get([]byte(key), 0, 0)
			if err != nil || !found {
				return fmt.Errorf("the get of %s failed: %v", key, err)
			}
			ok, err := thread.connection.Transaction([]client.Condition{{Key: []byte(key), Version: heldVersion}},
				[]client.Effect{{Type: 0, Key: []byte(key), Value: value}, {Type: 2, Key: []byte(counterKey(tenant)), Amount: 1}})
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "batch", variant: "plain", operation: func(thread *benchmarkThread) error {
			tenant := thread.random.IntN(tenants)
			key := itemKey(tenant, thread.random.IntN(itemsPerTenant))
			found, _, _, _, err := thread.connection.Get([]byte(key), 0, 0)
			if err != nil || !found {
				return fmt.Errorf("the get of %s failed: %v", key, err)
			}
			if err := thread.connection.Put([]byte(key), value); err != nil {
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
			found, _, readValue, _, err := thread.connection.Get(key, 0, 0)
			if err != nil {
				return err
			}
			now := time.Now().UnixNano()
			if found && len(readValue) >= 8 && int64(binary.BigEndian.Uint64(readValue)) > now && !bytes.Equal(readValue[8:], thread.owner) {
				return nil
			}
			return thread.connection.Put(key, append(binary.BigEndian.AppendUint64(nil, uint64(now+5_000_000_000)), thread.owner...))
		}},
	)
	testCases = append(testCases, operationCases()...)
	return testCases
}

// scanPages resumes each page after the last key of the page before it.
func scanPages(thread *benchmarkThread, prefix []byte, flags byte, each func(key []byte)) (int, error) {
	total := 0
	var cursor []byte
	for {
		more, last, n, err := thread.connection.Scan(prefix, flags, cursor, 1<<31-1, func(key []byte, _ uint64, _ []byte) { each(key) })
		if err != nil {
			return 0, err
		}
		total += n
		if !more {
			return total, nil
		}
		cursor, flags = append(cursor[:0], last...), flags|client.FlagResume
	}
}

func scanAllEntries(thread *benchmarkThread) error {
	n, err := scanPages(thread, []byte(randomTenantPrefix(thread)), 0, func([]byte) {})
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
		found, heldVersion, _, _, err := thread.connection.Get([]byte(key), client.FlagKeysOnly, 0)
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
