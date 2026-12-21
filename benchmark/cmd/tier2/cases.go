package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"gologdb/benchmark/client"
)

func rangeOf(prefix string) (string, string) { return prefix, upperBound(prefix) }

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
		testCase{name: "get", way: "pg", op: func(w *worker) error {
			var v []byte
			var ver int64
			return w.p.QueryRow(w.ctx, `SELECT value, version FROM kv WHERE key = $1`, randomItem(w)).Scan(&v, &ver)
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
		testCase{name: "multiget", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "multiget", way: "pg", op: func(w *worker) error {
			rows, err := w.p.Query(w.ctx, `SELECT key, value, version FROM kv WHERE key = ANY($1)`, mgKeys(w))
			if err != nil {
				return err
			}
			present := 0
			for rows.Next() {
				var k string
				var v []byte
				var ver int64
				if err := rows.Scan(&k, &v, &ver); err != nil {
					return err
				}
				if len(v) != valueSize {
					return fmt.Errorf("the value of %s has %d bytes", k, len(v))
				}
				present++
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if present < 10 {
				return fmt.Errorf("the query found %d keys", present)
			}
			return nil
		}},
	)

	cs = append(cs,
		testCase{name: "put", way: "plain", op: func(w *worker) error { return w.g.Put([]byte(randomItem(w)), value) }},
		testCase{name: "put", way: "pg", op: func(w *worker) error {
			tag, err := w.p.Exec(w.ctx, `UPDATE kv SET value = $2, version = version + 1 WHERE key = $1`, randomItem(w), value)
			if err == nil && tag.RowsAffected() != 1 {
				err = errors.New("the key is missing")
			}
			return err
		}},
	)

	fillScratch := func(e *env, sql bool) error {
		e.scratchNext.Store(0)
		if sql {
			p := e.dialPG(context.Background())
			defer p.Close(context.Background())
			if _, err := p.Exec(context.Background(), `DELETE FROM kv WHERE key >= 'scratch/' AND key < 'scratch0'`); err != nil {
				return err
			}
		}
		var wg sync.WaitGroup
		var first error
		var mu sync.Mutex
		var idx int64
		for t := 0; t < 32; t++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var c *client.Conn
				var p *pgx.Conn
				if sql {
					p = e.dialPG(context.Background())
					defer p.Close(context.Background())
				} else {
					c = e.dialGologdb()
					defer c.Close()
				}
				for {
					mu.Lock()
					i := idx
					idx++
					mu.Unlock()
					if i >= scratchKeys {
						return
					}
					var err error
					if sql {
						_, err = p.Exec(context.Background(), `INSERT INTO kv (key, value, version) VALUES ($1, $2, 1)`, scratchKey(int(i)), value)
					} else {
						err = c.Put([]byte(scratchKey(int(i))), value)
					}
					if err != nil {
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
	}
	cs = append(cs,
		testCase{name: "delete", way: "plain", setup: func(e *env) error { return fillScratch(e, false) }, op: func(w *worker) error {
			i := w.scratchNext.Add(1) - 1
			if i >= scratchKeys {
				return errDone
			}
			return w.g.Delete([]byte(scratchKey(int(i))))
		}},
		testCase{name: "delete", way: "pg", setup: func(e *env) error { return fillScratch(e, true) }, op: func(w *worker) error {
			i := w.scratchNext.Add(1) - 1
			if i >= scratchKeys {
				return errDone
			}
			_, err := w.p.Exec(w.ctx, `DELETE FROM kv WHERE key = $1`, scratchKey(int(i)))
			return err
		}},
	)

	cs = append(cs,
		testCase{name: "exists", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "exists", way: "pg", op: func(w *worker) error {
			var ok bool
			return w.p.QueryRow(w.ctx, `SELECT EXISTS (SELECT FROM kv WHERE key = $1)`, randomItem(w)).Scan(&ok)
		}},
	)

	cs = append(cs,
		testCase{name: "listkeys", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "listkeys", way: "pg", op: func(w *worker) error {
			lo, hi := rangeOf(randomTenantPrefix(w))
			rows, err := w.p.Query(w.ctx, `SELECT key FROM kv WHERE key >= $1 AND key < $2 ORDER BY key LIMIT 100`, lo, hi)
			if err != nil {
				return err
			}
			n := 0
			for rows.Next() {
				var k string
				if err := rows.Scan(&k); err != nil {
					return err
				}
				n++
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if n != 100 {
				return fmt.Errorf("the query returned %d rows", n)
			}
			return nil
		}},
	)

	cs = append(cs,
		testCase{name: "limit", way: "tier2", op: func(w *worker) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), 0, nil, 10, func([]byte, uint64, []byte) {})
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "limit", way: "plain", op: func(w *worker) error {
			return scanAllEntries(w)
		}},
		testCase{name: "limit", way: "pg", op: func(w *worker) error {
			lo, hi := rangeOf(randomTenantPrefix(w))
			return readRows(w, `SELECT key, value, version FROM kv WHERE key >= $1 AND key < $2 ORDER BY key LIMIT 10`, 10, lo, hi)
		}},
	)

	cs = append(cs,
		testCase{name: "reverse", way: "tier2", op: func(w *worker) error {
			_, _, n, err := w.g.Scan([]byte(randomTenantPrefix(w)), client.FlagReverse, nil, 10, func([]byte, uint64, []byte) {})
			if err == nil && n != 10 {
				err = fmt.Errorf("scan returned %d entries", n)
			}
			return err
		}},
		testCase{name: "reverse", way: "plain", op: func(w *worker) error {
			return scanAllEntries(w)
		}},
		testCase{name: "reverse", way: "pg", op: func(w *worker) error {
			lo, hi := rangeOf(randomTenantPrefix(w))
			return readRows(w, `SELECT key, value, version FROM kv WHERE key >= $1 AND key < $2 ORDER BY key DESC LIMIT 10`, 10, lo, hi)
		}},
	)

	cs = append(cs,
		testCase{name: "cursor", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "cursor", way: "pg", op: func(w *worker) error {
			t := w.rng.IntN(tenants)
			return readRows(w, `SELECT key, value, version FROM kv WHERE key > $1 AND key < $2 ORDER BY key LIMIT 100`, 100, itemKey(t, 2499), upperBound(tenantPrefix(t)))
		}},
	)

	cs = append(cs,
		testCase{name: "count", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "count", way: "pg", op: func(w *worker) error {
			lo, hi := rangeOf(randomTenantPrefix(w))
			var n int64
			err := w.p.QueryRow(w.ctx, `SELECT count(*) FROM kv WHERE key >= $1 AND key < $2`, lo, hi).Scan(&n)
			if err == nil && n != itemsPerTenant {
				err = fmt.Errorf("the count is %d", n)
			}
			return err
		}},
	)

	cs = append(cs,
		testCase{name: "groupcount", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "groupcount", way: "pg", op: func(w *worker) error {
			rows, err := w.p.Query(w.ctx, `SELECT substr(key, 1, 11), count(*) FROM kv WHERE key >= 'tenant/' AND key < 'tenant0' GROUP BY 1`)
			if err != nil {
				return err
			}
			n := 0
			for rows.Next() {
				var g string
				var c int64
				if err := rows.Scan(&g, &c); err != nil {
					return err
				}
				n++
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if n != tenants {
				return fmt.Errorf("the query returned %d groups", n)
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
		testCase{name: "condget", way: "tier2", begin: hold, op: func(w *worker) error {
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
		testCase{name: "condget", way: "pg", begin: func(w *worker) error {
			for i := 0; i < 100; i++ {
				k := randomItem(w)
				var v int64
				if err := w.p.QueryRow(w.ctx, `SELECT version FROM kv WHERE key = $1`, k).Scan(&v); err != nil {
					return err
				}
				w.held[k] = uint64(v)
			}
			return nil
		}, op: func(w *worker) error {
			k, v := heldKey(w)
			rows, err := w.p.Query(w.ctx, `SELECT value, version FROM kv WHERE key = $1 AND version <> $2`, k, int64(v))
			if err != nil {
				return err
			}
			for rows.Next() {
				var current []byte
				var version int64
				if err := rows.Scan(&current, &version); err != nil {
					return err
				}
				return fmt.Errorf("the version of %s changed to %d", k, version)
			}
			return rows.Err()
		}},
	)

	cs = append(cs,
		testCase{name: "batch", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "batch", way: "pg", op: func(w *worker) error {
			t := w.rng.IntN(tenants)
			k := itemKey(t, w.rng.IntN(itemsPerTenant))
			var ver int64
			if err := w.p.QueryRow(w.ctx, `SELECT version FROM kv WHERE key = $1`, k).Scan(&ver); err != nil {
				return err
			}
			tx, err := w.p.Begin(w.ctx)
			if err != nil {
				return err
			}
			tag, err := tx.Exec(w.ctx, `UPDATE kv SET value = $2, version = version + 1 WHERE key = $1 AND version = $3`, k, value, ver)
			if err == nil && tag.RowsAffected() != 1 {
				err = errors.New("the condition failed")
			}
			if err == nil {
				_, err = tx.Exec(w.ctx, `UPDATE counters SET n = n + 1 WHERE key = $1`, counterKey(t))
			}
			if err != nil {
				tx.Rollback(w.ctx)
				return err
			}
			return tx.Commit(w.ctx)
		}},
	)

	cs = append(cs,
		testCase{name: "lease", way: "tier2", op: func(w *worker) error {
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
		testCase{name: "lease", way: "pg", op: func(w *worker) error {
			var expiry int64
			err := w.p.QueryRow(w.ctx, `UPDATE leases SET owner = $2, expiry = (extract(epoch FROM clock_timestamp()) * 1000)::bigint + 5000
WHERE key = $1 AND (expiry < (extract(epoch FROM clock_timestamp()) * 1000)::bigint OR owner = $2) RETURNING expiry`,
				leaseKey(w.rng.IntN(leaseKeys)), string(w.owner)).Scan(&expiry)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		}},
	)
	return cs
}

func readRows(w *worker, query string, want int, args ...any) error {
	rows, err := w.p.Query(w.ctx, query, args...)
	if err != nil {
		return err
	}
	n := 0
	for rows.Next() {
		var k string
		var v []byte
		var ver int64
		if err := rows.Scan(&k, &v, &ver); err != nil {
			return err
		}
		if len(v) != valueSize {
			return fmt.Errorf("the value of %s has %d bytes", k, len(v))
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != want {
		return fmt.Errorf("the query returned %d rows", n)
	}
	return nil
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
