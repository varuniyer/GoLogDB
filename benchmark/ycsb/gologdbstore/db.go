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
	rowCodec   *util.RowCodec
}

type creator struct{}

func (creator) Create(workloadProperties *properties.Properties) (ycsb.DB, error) {
	dir := workloadProperties.GetString("gologdbstore.dir", "")
	if dir == "" {
		return nil, errors.New("the property gologdbstore.dir must name a directory")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	openedStore, err := store.Open(dir)
	if err != nil {
		return nil, err
	}
	created := &database{store: openedStore, pending: make(chan pendingWrite), fieldCount: int(workloadProperties.GetInt64(prop.FieldCount, prop.FieldCountDefault)), rowCodec: util.NewRowCodec(workloadProperties)}
	go created.commitGroups()
	return created, nil
}

func (database *database) commitGroups() {
	for {
		group := []pendingWrite{<-database.pending}
		timer := time.NewTimer(store.GroupCommitWait)
	collect:
		for {
			select {
			case next := <-database.pending:
				group = append(group, next)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		err := database.store.Update(func(transaction *store.Transaction) error {
			for i, queuedWrite := range group {
				if i > 0 {
					transaction.Advance()
				}
				queuedWrite.write(transaction)
			}
			return nil
		})
		for _, queuedWrite := range group {
			queuedWrite.done <- err
		}
	}
}

func (database *database) commit(write func(*store.Transaction)) error {
	queuedWrite := pendingWrite{write, make(chan error, 1)}
	database.pending <- queuedWrite
	return <-queuedWrite.done
}

func (database *database) Close() error { return database.store.Close() }

func (database *database) InitThread(ctx context.Context, _ int, _ int) context.Context { return ctx }

func (database *database) CleanupThread(context.Context) {}

func (database *database) get(table, key string) (value []byte, found bool, err error) {
	err = database.store.View(func(reader store.Reader) error {
		value, _, found, err = reader.Get(rows.Key(table, key))
		return err
	})
	return value, found, err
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
	scannedRows := make([]map[string][]byte, 0, count)
	err := database.store.View(func(reader store.Reader) error {
		entries, _, err := reader.Scan(store.Range{Prefix: rows.TablePrefix(table), Resume: true, After: rows.CursorBefore(table, startKey)}, false, count)
		for _, entry := range entries {
			row, decodeErr := database.rowCodec.Decode(entry.Value, fields)
			if decodeErr != nil {
				return decodeErr
			}
			scannedRows = append(scannedRows, row)
		}
		return err
	})
	return scannedRows, err
}

func (database *database) Update(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := rows.UpdatedRow(database.rowCodec, database.fieldCount, key, values, func() ([]byte, bool, error) { return database.get(table, key) })
	if err != nil {
		return err
	}
	return database.commit(func(transaction *store.Transaction) { transaction.Put(rows.Key(table, key), row) })
}

func (database *database) Insert(_ context.Context, table string, key string, values map[string][]byte) error {
	row, err := database.rowCodec.Encode(nil, values)
	if err != nil {
		return err
	}
	return database.commit(func(transaction *store.Transaction) { transaction.Put(rows.Key(table, key), row) })
}

func (database *database) Delete(_ context.Context, table string, key string) error {
	return database.commit(func(transaction *store.Transaction) { transaction.Delete(rows.Key(table, key)) })
}

func init() {
	ycsb.RegisterDBCreator("gologdbstore", creator{})
}
