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
		testCase{name: "get", variant: "plain", operation: func(w *benchmarkThread) error {
			found, _, v, _, err := w.g.Get([]byte(randomItem(w)), 0, 0)
			if err == nil && (!found || len(v) != valueSize) {
				err = errors.New("get returned no value")
			}
			return err
		}},
	)

	multiGetKeys := func(w *benchmarkThread) []string {
		keys := make([]string, 20)
		for i := range keys {
			if i%4 == 3 {
				keys[i] = itemKey(w.random.IntN(tenants), itemsPerTenant+w.random.IntN(1000))
			} else {
				keys[i] = randomItem(w)
			}
		}
		return keys
	}
	testCases = append(testCases,
		testCase{name: "multiget", variant: "extended", operation: func(w *benchmarkThread) error {
			keys := multiGetKeys(w)
			values := make([][]byte, len(keys))
			for i, k := range keys {
				values[i] = []byte(k)
			}
			present := 0
			n, err := w.g.MultiGet(values, func(int, uint64, []byte) { present++ })
			if err == nil && (n != 20 || present != 15) {
				err = fmt.Errorf("multi-get answered %d keys and found %d", n, present)
			}
			return err
		}},
		testCase{name: "multiget", variant: "plain", operation: func(w *benchmarkThread) error {
			present := 0
			for _, k := range multiGetKeys(w) {
				found, _, _, _, err := w.g.Get([]byte(k), 0, 0)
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
		testCase{name: "put", variant: "plain", operation: func(w *benchmarkThread) error { return w.g.Put([]byte(randomItem(w)), value) }},
	)

	testCases = append(testCases,
		testCase{name: "delete", variant: "plain", setup: loadTemporaryKeys, operation: func(w *benchmarkThread) error {
			i := w.nextTemporaryKey.Add(1) - 1
			if i >= temporaryKeyCount {
				return errDone
			}
			return w.g.Delete([]byte(temporaryKey(int(i))))
		}},
	)

	testCases = append(testCases,
		testCase{name: "exists", variant: "extended", operation: func(w *benchmarkThread) error {
			found, _, _, _, err := w.g.Get([]byte(randomItem(w)), client.FlagKeysOnly, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
		testCase{name: "exists", variant: "plain", operation: func(w *benchmarkThread) error {
			found, _, _, _, err := w.g.Get([]byte(randomItem(w)), 0, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "listkeys", variant: "extended", operation: func(w *benchmarkThread) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), client.FlagKeysOnly, nil, 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "listkeys", variant: "plain", operation: func(w *benchmarkThread) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), 0, nil, 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "limit", variant: "extended", operation: func(w *benchmarkThread) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), 0, nil, 10, func([]byte, uint64, []byte) {})
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "limit", variant: "plain", operation: func(w *benchmarkThread) error {
			return scanAllEntries(w)
		}},
	)

	testCases = append(testCases,
		testCase{name: "reverse", variant: "extended", operation: func(w *benchmarkThread) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), client.FlagReverse, nil, 10, func([]byte, uint64, []byte) {})
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "reverse", variant: "plain", operation: func(w *benchmarkThread) error {
			return scanAllEntries(w)
		}},
	)

	testCases = append(testCases,
		testCase{name: "cursor", variant: "extended", operation: func(w *benchmarkThread) error {
			t := w.random.IntN(tenants)
			_, _, n, err := w.g.Scan([]byte(tenantPrefix(t)), client.FlagResume, []byte(itemKey(t, 2499)), 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "cursor", variant: "plain", operation: func(w *benchmarkThread) error {
			t := w.random.IntN(tenants)
			_, _, n, err := w.g.Scan([]byte(tenantPrefix(t)), 0, nil, 2600, func([]byte, uint64, []byte) {})
			if err == nil && n != 2600 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "count", variant: "extended", operation: func(w *benchmarkThread) error {
			n, err := w.g.Count([]byte(randomTenantPrefix(w)))
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
		testCase{name: "count", variant: "plain", operation: func(w *benchmarkThread) error {
			n, err := scanPages(w, []byte(randomTenantPrefix(w)), client.FlagKeysOnly, func([]byte) {})
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "groupcount", variant: "extended", operation: func(w *benchmarkThread) error {
			n, err := w.g.CountByDelimiter([]byte("tenant/"), '/')
			if err == nil && n != tenants {
				err = fmt.Errorf("the query returned %d groups", n)
			}
			return err
		}},
		testCase{name: "groupcount", variant: "plain", operation: func(w *benchmarkThread) error {
			groups := map[string]int{}
			if _, err := scanPages(w, []byte("tenant/"), client.FlagKeysOnly, func(key []byte) { groups[string(key[:11])]++ }); err != nil {
				return err
			}
			if len(groups) != tenants {
				return fmt.Errorf("the scan found %d groups", len(groups))
			}
			return nil
		}},
	)

	testCases = append(testCases,
		testCase{name: "condget", variant: "extended", begin: holdVersions, operation: func(w *benchmarkThread) error {
			k, v := heldKey(w)
			found, _, _, hasValue, err := w.g.Get([]byte(k), 0, v)
			if err == nil && (!found || hasValue) {
				err = errors.New("the key changed or the value came back")
			}
			return err
		}},
		testCase{name: "condget", variant: "plain", begin: holdVersions, operation: func(w *benchmarkThread) error {
			k, _ := heldKey(w)
			found, _, _, _, err := w.g.Get([]byte(k), 0, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	testCases = append(testCases,
		testCase{name: "batch", variant: "extended", operation: func(w *benchmarkThread) error {
			t := w.random.IntN(tenants)
			k := itemKey(t, w.random.IntN(itemsPerTenant))
			found, v, _, _, err := w.g.Get([]byte(k), 0, 0)
			if err != nil || !found {
				return fmt.Errorf("the get of %s failed: %v", k, err)
			}
			ok, err := w.g.Transaction([]client.Condition{{Key: []byte(k), Version: v}},
				[]client.Effect{{Type: 0, Key: []byte(k), Value: value}, {Type: 2, Key: []byte(counterKey(t)), Amount: 1}})
			if err == nil && !ok {
				err = errors.New("the condition failed")
			}
			return err
		}},
		testCase{name: "batch", variant: "plain", operation: func(w *benchmarkThread) error {
			t := w.random.IntN(tenants)
			k := itemKey(t, w.random.IntN(itemsPerTenant))
			found, _, _, _, err := w.g.Get([]byte(k), 0, 0)
			if err != nil || !found {
				return fmt.Errorf("the get of %s failed: %v", k, err)
			}
			if err := w.g.Put([]byte(k), value); err != nil {
				return err
			}
			return plainCounter(w, t)
		}},
	)

	testCases = append(testCases,
		testCase{name: "lease", variant: "extended", operation: func(w *benchmarkThread) error {
			_, err := w.g.Lease([]byte(leaseKey(w.random.IntN(leaseKeys))), w.owner, 5000)
			return err
		}},
		testCase{name: "lease", variant: "plain", operation: func(w *benchmarkThread) error {
			k := []byte(leaseKey(w.random.IntN(leaseKeys)))
			found, _, v, _, err := w.g.Get(k, 0, 0)
			if err != nil {
				return err
			}
			now := time.Now().UnixNano()
			if found && len(v) >= 8 && int64(binary.BigEndian.Uint64(v)) > now && !bytes.Equal(v[8:], w.owner) {
				return nil
			}
			return w.g.Put(k, append(binary.BigEndian.AppendUint64(nil, uint64(now+5_000_000_000)), w.owner...))
		}},
	)
	testCases = append(testCases, operationCases()...)
	return testCases
}

// scanPages resumes each page after the last key of the page before it.
func scanPages(w *benchmarkThread, prefix []byte, flags byte, each func(key []byte)) (int, error) {
	total := 0
	var cursor []byte
	for {
		more, last, n, err := w.g.Scan(prefix, flags, cursor, 1<<31-1, func(key []byte, _ uint64, _ []byte) { each(key) })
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

func scanAllEntries(w *benchmarkThread) error {
	n, err := scanPages(w, []byte(randomTenantPrefix(w)), 0, func([]byte) {})
	if err == nil && n != itemsPerTenant {
		err = fmt.Errorf("the scan found %d entries", n)
	}
	return err
}

func randomTenantPrefix(w *benchmarkThread) string { return tenantPrefix(w.random.IntN(tenants)) }

func holdVersions(w *benchmarkThread) error {
	for i := 0; i < 100; i++ {
		k := randomItem(w)
		found, v, _, _, err := w.g.Get([]byte(k), client.FlagKeysOnly, 0)
		if err != nil || !found {
			return fmt.Errorf("the version of %s could not be read: %v", k, err)
		}
		w.versionsOfKeys[k] = v
	}
	return nil
}

// heldKey returns a random key of the benchmark thread's versions of keys with its version.
func heldKey(w *benchmarkThread) (string, uint64) {
	n := w.random.IntN(len(w.versionsOfKeys))
	for k, v := range w.versionsOfKeys {
		if n == 0 {
			return k, v
		}
		n--
	}
	return "", 0
}
