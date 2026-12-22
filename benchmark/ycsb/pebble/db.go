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
	rowCodec   *util.RowCodec
}

type creator struct{}

func (creator) Create(workloadProperties *properties.Properties) (ycsb.DB, error) {
	dir := workloadProperties.GetString("pebble.dir", "")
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
	return &database{store: store, fieldCount: int(workloadProperties.GetInt64(prop.FieldCount, prop.FieldCountDefault)), rowCodec: util.NewRowCodec(workloadProperties)}, nil
}

func (database *database) Close() error { return database.store.Close() }

func (database *database) InitThread(ctx context.Context, _ int, _ int) context.Context { return ctx }

func (database *database) CleanupThread(context.Context) {}

func (database *database) get(table, key string) (value []byte, found bool, err error) {
	readValue, closer, err := database.store.Get(rows.Key(table, key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer closer.Close()
	return append([]byte(nil), readValue...), true, nil
}

func (database *database) Read(_ context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	value, found, err := database.get(table, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, rows.NotFound(key)
	}
	return database.rowCodec.Decode(value, fields)
}

func (database *database) Scan(_ context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	prefix := rows.TablePrefix(table)
	iter, err := database.store.NewIter(&pebble.IterOptions{LowerBound: rows.Key(table, startKey), UpperBound: append(append([]byte(nil), prefix[:len(prefix)-1]...), '0')})
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	scannedRows := make([]map[string][]byte, 0, count)
	for ok := iter.First(); ok && len(scannedRows) < count; ok = iter.Next() {
		row, err := database.rowCodec.Decode(iter.Value(), fields)
		if err != nil {
			return scannedRows, err
		}
		scannedRows = append(scannedRows, row)
	}
	return scannedRows, iter.Error()
}

// Update, Insert, and Delete write with pebble.Sync, so the write-ahead log reaches the disk before the call returns.
func (database *database) Update(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := rows.UpdatedRow(database.rowCodec, database.fieldCount, key, values, func() ([]byte, bool, error) { return database.get(table, key) })
	if err != nil {
		return err
	}
	return database.store.Set(rows.Key(table, key), row, pebble.Sync)
}

func (database *database) Insert(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := database.rowCodec.Encode(nil, values)
	if err != nil {
		return err
	}
	return database.store.Set(rows.Key(table, key), row, pebble.Sync)
}

func (database *database) Delete(_ context.Context, table string, key string) error {
	return database.store.Delete(rows.Key(table, key), pebble.Sync)
}

func init() {
	ycsb.RegisterDBCreator("pebble", creator{})
}
