// Package pebble is a go-ycsb binding that runs the Pebble store inside the go-ycsb process.
package pebble

import (
	"context"
	"errors"
	"os"

	"github.com/cockroachdb/pebble"
	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
	"github.com/pingcap/go-ycsb/pkg/ycsb"

	"gologdb/benchmark/ycsb/rows"
)

type database struct {
	store      *pebble.DB
	fieldCount int
	r          *util.RowCodec
}

type creator struct{}

func (creator) Create(p *properties.Properties) (ycsb.DB, error) {
	dir := p.GetString("pebble.dir", "")
	if dir == "" {
		return nil, errors.New("the property pebble.dir must name a directory")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	store, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		return nil, err
	}
	return &database{store: store, fieldCount: int(p.GetInt64(prop.FieldCount, prop.FieldCountDefault)), r: util.NewRowCodec(p)}, nil
}

func (d *database) Close() error { return d.store.Close() }

func (d *database) InitThread(ctx context.Context, _ int, _ int) context.Context { return ctx }

func (d *database) CleanupThread(context.Context) {}

func (d *database) get(table, key string) (value []byte, found bool, err error) {
	v, closer, err := d.store.Get(rows.Key(table, key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer closer.Close()
	return append([]byte(nil), v...), true, nil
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
	prefix := rows.TablePrefix(table)
	iter, err := d.store.NewIter(&pebble.IterOptions{LowerBound: rows.Key(table, startKey), UpperBound: append(append([]byte(nil), prefix[:len(prefix)-1]...), '0')})
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	scannedRows := make([]map[string][]byte, 0, count)
	for ok := iter.First(); ok && len(scannedRows) < count; ok = iter.Next() {
		m, err := d.r.Decode(iter.Value(), fields)
		if err != nil {
			return scannedRows, err
		}
		scannedRows = append(scannedRows, m)
	}
	return scannedRows, iter.Error()
}

// Update, Insert, and Delete write with pebble.Sync, so the write-ahead log reaches the disk before the call returns.
func (d *database) Update(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := rows.UpdatedRow(d.r, d.fieldCount, key, values, func() ([]byte, bool, error) { return d.get(table, key) })
	if err != nil {
		return err
	}
	return d.store.Set(rows.Key(table, key), row, pebble.Sync)
}

func (d *database) Insert(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := d.r.Encode(nil, values)
	if err != nil {
		return err
	}
	return d.store.Set(rows.Key(table, key), row, pebble.Sync)
}

func (d *database) Delete(_ context.Context, table string, key string) error {
	return d.store.Delete(rows.Key(table, key), pebble.Sync)
}

func init() {
	ycsb.RegisterDBCreator("pebble", creator{})
}
