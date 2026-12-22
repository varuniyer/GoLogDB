// Package gologdbstore is a go-ycsb binding that runs gologdb's store package inside the go-ycsb process.
package gologdbstore

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
	"github.com/pingcap/go-ycsb/pkg/ycsb"

	"gologdb/benchmark/ycsb/rows"
	"gologdb/store"
)

// A pendingWrite is one write that waits for the commit that holds it.
type pendingWrite struct {
	write func(*store.Transaction)
	done  chan error
}

type database struct {
	store      *store.Store
	pending    chan pendingWrite
	fieldCount int
	r          *util.RowCodec
}

type creator struct{}

func (creator) Create(p *properties.Properties) (ycsb.DB, error) {
	dir := p.GetString("gologdbstore.dir", "")
	if dir == "" {
		return nil, errors.New("the property gologdbstore.dir must name a directory")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	st, err := store.Open(dir)
	if err != nil {
		return nil, err
	}
	d := &database{store: st, pending: make(chan pendingWrite), fieldCount: int(p.GetInt64(prop.FieldCount, prop.FieldCountDefault)), r: util.NewRowCodec(p)}
	go d.commitGroups()
	return d, nil
}

func (d *database) commitGroups() {
	for {
		group := []pendingWrite{<-d.pending}
		timer := time.NewTimer(store.GroupCommitWait)
	collect:
		for {
			select {
			case next := <-d.pending:
				group = append(group, next)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		err := d.store.Update(func(transaction *store.Transaction) error {
			for i, s := range group {
				if i > 0 {
					transaction.Advance()
				}
				s.write(transaction)
			}
			return nil
		})
		for _, s := range group {
			s.done <- err
		}
	}
}

func (d *database) commit(write func(*store.Transaction)) error {
	s := pendingWrite{write, make(chan error, 1)}
	d.pending <- s
	return <-s.done
}

func (d *database) Close() error { return d.store.Close() }

func (d *database) InitThread(ctx context.Context, _ int, _ int) context.Context { return ctx }

func (d *database) CleanupThread(context.Context) {}

func (d *database) get(table, key string) (value []byte, found bool, err error) {
	err = d.store.View(func(r store.Reader) error {
		value, _, found, err = r.Get(rows.Key(table, key))
		return err
	})
	return value, found, err
}

func (d *database) Read(_ context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	value, found, err := d.get(table, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, rows.NotFound(key)
	}
	return d.r.Decode(value, fields)
}

func (d *database) Scan(_ context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	scannedRows := make([]map[string][]byte, 0, count)
	err := d.store.View(func(r store.Reader) error {
		entries, _, err := r.Scan(store.Range{Prefix: rows.TablePrefix(table), Resume: true, After: rows.CursorBefore(table, startKey)}, false, count)
		for _, e := range entries {
			m, decodeErr := d.r.Decode(e.Value, fields)
			if decodeErr != nil {
				return decodeErr
			}
			scannedRows = append(scannedRows, m)
		}
		return err
	})
	return scannedRows, err
}

func (d *database) Update(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := rows.UpdatedRow(d.r, d.fieldCount, key, values, func() ([]byte, bool, error) { return d.get(table, key) })
	if err != nil {
		return err
	}
	return d.commit(func(transaction *store.Transaction) { transaction.Put(rows.Key(table, key), row) })
}

func (d *database) Insert(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := d.r.Encode(nil, values)
	if err != nil {
		return err
	}
	return d.commit(func(transaction *store.Transaction) { transaction.Put(rows.Key(table, key), row) })
}

func (d *database) Delete(_ context.Context, table string, key string) error {
	return d.commit(func(transaction *store.Transaction) { transaction.Delete(rows.Key(table, key)) })
}

func init() {
	ycsb.RegisterDBCreator("gologdbstore", creator{})
}
