package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"gologdb/benchmark/client"
)

func cases() []testCase {
	var cs []testCase
	cs = append(cs,
		testCase{name: "get", way: "plain", op: func(w *worker) error {
			found, _, v, _, err := w.g.Get([]byte(randomItem(w)), 0, 0)
			if err == nil && (!found || len(v) != valueSize) {
				err = errors.New("get returned no value")
			}
			return err
		}},
	)

	mgKeys := func(w *worker) []string {
		keys := make([]string, 20)
		for i := range keys {
			if i%4 == 3 {
				keys[i] = itemKey(w.rng.IntN(tenants), itemsPerTenant+w.rng.IntN(1000))
			} else {
				keys[i] = randomItem(w)
			}
		}
		return keys
	}
	cs = append(cs,
		testCase{name: "multiget", way: "extended", op: func(w *worker) error {
			keys := mgKeys(w)
			bs := make([][]byte, len(keys))
			for i, k := range keys {
				bs[i] = []byte(k)
			}
			present := 0
			n, err := w.g.MultiGet(bs, func(int, uint64, []byte) { present++ })
			if err == nil && (n != 20 || present != 15) {
				err = fmt.Errorf("multi-get answered %d keys and found %d", n, present)
			}
			return err
		}},
		testCase{name: "multiget", way: "plain", op: func(w *worker) error {
			present := 0
			for _, k := range mgKeys(w) {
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

	cs = append(cs,
		testCase{name: "put", way: "plain", op: func(w *worker) error { return w.g.Put([]byte(randomItem(w)), value) }},
	)

	cs = append(cs,
		testCase{name: "delete", way: "plain", setup: func(e *env) error {
			e.scratchNext.Store(0)
			var wg sync.WaitGroup
			var first error
			var mu sync.Mutex
			var idx int64
			for t := 0; t < 32; t++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					c := e.dialGologdb()
					defer c.Close()
					for {
						mu.Lock()
						i := idx
						idx++
						mu.Unlock()
						if i >= scratchKeys {
							return
						}
						if err := c.Put([]byte(scratchKey(int(i))), value); err != nil {
							mu.Lock()
							first = err
							mu.Unlock()
							return
						}
					}
				}()
			}
			wg.Wait()
			return first
		}, op: func(w *worker) error {
			i := w.scratchNext.Add(1) - 1
			if i >= scratchKeys {
				return errDone
			}
			return w.g.Delete([]byte(scratchKey(int(i))))
		}},
	)

	cs = append(cs,
		testCase{name: "exists", way: "extended", op: func(w *worker) error {
			found, _, _, _, err := w.g.Get([]byte(randomItem(w)), client.FlagKeysOnly, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
		testCase{name: "exists", way: "plain", op: func(w *worker) error {
			found, _, _, _, err := w.g.Get([]byte(randomItem(w)), 0, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	cs = append(cs,
		testCase{name: "listkeys", way: "extended", op: func(w *worker) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), client.FlagKeysOnly, nil, 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "listkeys", way: "plain", op: func(w *worker) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), 0, nil, 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
	)

	cs = append(cs,
		testCase{name: "limit", way: "extended", op: func(w *worker) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), 0, nil, 10, func([]byte, uint64, []byte) {})
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "limit", way: "plain", op: func(w *worker) error {
			return scanAllEntries(w)
		}},
	)

	cs = append(cs,
		testCase{name: "reverse", way: "extended", op: func(w *worker) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), client.FlagReverse, nil, 10, func([]byte, uint64, []byte) {})
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "reverse", way: "plain", op: func(w *worker) error {
			return scanAllEntries(w)
		}},
	)

	cs = append(cs,
		testCase{name: "cursor", way: "extended", op: func(w *worker) error {
			t := w.rng.IntN(tenants)
			_, _, n, err := w.g.Scan([]byte(tenantPrefix(t)), client.FlagResume, []byte(itemKey(t, 2499)), 100, func([]byte, uint64, []byte) {})
			if err == nil && n != 100 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "cursor", way: "plain", op: func(w *worker) error {
			t := w.rng.IntN(tenants)
			_, _, n, err := w.g.Scan([]byte(tenantPrefix(t)), 0, nil, 2600, func([]byte, uint64, []byte) {})
			if err == nil && n != 2600 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
	)

	cs = append(cs,
		testCase{name: "count", way: "extended", op: func(w *worker) error {
			n, err := w.g.Count([]byte(randomTenantPrefix(w)))
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
		testCase{name: "count", way: "plain", op: func(w *worker) error {
			n, err := scanPages(w, []byte(randomTenantPrefix(w)), client.FlagKeysOnly, func([]byte) {})
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
	)

	cs = append(cs,
		testCase{name: "groupcount", way: "extended", op: func(w *worker) error {
			n, err := w.g.CountByDelimiter([]byte("tenant/"), '/')
			if err == nil && n != tenants {
				err = fmt.Errorf("the query returned %d groups", n)
			}
			return err
		}},
		testCase{name: "groupcount", way: "plain", op: func(w *worker) error {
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

	hold := func(w *worker) error {
		for i := 0; i < 100; i++ {
			k := randomItem(w)
			found, v, _, _, err := w.g.Get([]byte(k), client.FlagKeysOnly, 0)
			if err != nil || !found {
				return fmt.Errorf("the version of %s could not be read: %v", k, err)
			}
			w.held[k] = v
		}
		return nil
	}
	heldKey := func(w *worker) (string, uint64) {
		n := w.rng.IntN(len(w.held))
		for k, v := range w.held {
			if n == 0 {
				return k, v
			}
			n--
		}
		return "", 0
	}
	cs = append(cs,
		testCase{name: "condget", way: "extended", begin: hold, op: func(w *worker) error {
			k, v := heldKey(w)
			found, _, _, hasValue, err := w.g.Get([]byte(k), 0, v)
			if err == nil && (!found || hasValue) {
				err = errors.New("the key changed or the value came back")
			}
			return err
		}},
		testCase{name: "condget", way: "plain", begin: hold, op: func(w *worker) error {
			k, _ := heldKey(w)
			found, _, _, _, err := w.g.Get([]byte(k), 0, 0)
			if err == nil && !found {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	cs = append(cs,
		testCase{name: "batch", way: "extended", op: func(w *worker) error {
			t := w.rng.IntN(tenants)
			k := itemKey(t, w.rng.IntN(itemsPerTenant))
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
		testCase{name: "batch", way: "plain", op: func(w *worker) error {
			t := w.rng.IntN(tenants)
			k := itemKey(t, w.rng.IntN(itemsPerTenant))
			found, _, _, _, err := w.g.Get([]byte(k), 0, 0)
			if err != nil || !found {
				return fmt.Errorf("the get of %s failed: %v", k, err)
			}
			if err := w.g.Put([]byte(k), value); err != nil {
				return err
			}
			_, _, c, has, err := w.g.Get([]byte(counterKey(t)), 0, 0)
			if err != nil {
				return err
			}
			n := int64(0)
			if has {
				if n, err = strconv.ParseInt(string(c), 10, 64); err != nil {
					return err
				}
			}
			return w.g.Put([]byte(counterKey(t)), strconv.AppendInt(nil, n+1, 10))
		}},
	)

	cs = append(cs,
		testCase{name: "lease", way: "extended", op: func(w *worker) error {
			_, err := w.g.Lease([]byte(leaseKey(w.rng.IntN(leaseKeys))), w.owner, 5000)
			return err
		}},
		testCase{name: "lease", way: "plain", op: func(w *worker) error {
			k := []byte(leaseKey(w.rng.IntN(leaseKeys)))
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
	return cs
}

// scanPages resumes each page after the last key of the page before it.
func scanPages(w *worker, prefix []byte, flags byte, each func(key []byte)) (int, error) {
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

func scanAllEntries(w *worker) error {
	n, err := scanPages(w, []byte(randomTenantPrefix(w)), 0, func([]byte) {})
	if err == nil && n != itemsPerTenant {
		err = fmt.Errorf("the scan found %d entries", n)
	}
	return err
}

func randomTenantPrefix(w *worker) string { return tenantPrefix(w.rng.IntN(tenants)) }
