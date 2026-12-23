// Package gologdb is a go-ycsb binding for gologdb's protocol version 1.
package gologdb

import (
	"context"
	"crypto/tls"
	"errors"
	"os"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
	"github.com/pingcap/go-ycsb/pkg/ycsb"

	"GoLogDB/benchmark/client"
	"GoLogDB/benchmark/ycsb/rows"
)

type database struct {
	address, name, password string
	tls                     *tls.Config
	fieldCount              int
	rowCodec                *util.RowCodec
}

type creator struct{}

type connectionKey struct{}

func (creator) Create(workloadProperties *properties.Properties) (ycsb.DB, error) {
	created := &database{address: workloadProperties.GetString("gologdb.address", "127.0.0.1:7001"), name: workloadProperties.GetString("gologdb.name", "ycsb"),
		fieldCount: int(workloadProperties.GetInt64(prop.FieldCount, prop.FieldCountDefault)), rowCodec: util.NewRowCodec(workloadProperties)}
	if certificateAuthorityFile := workloadProperties.GetString("gologdb.certificate_authority_file", ""); certificateAuthorityFile != "" {
		var err error
		if created.tls, err = client.TLSConfiguration(certificateAuthorityFile); err != nil {
			return nil, err
		}
	}
	if file := workloadProperties.GetString("gologdb.password_file", ""); file != "" {
		password, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		created.password = string(password)
	}
	// The first login of a credential derives a key, so one login completes before the threads' logins.
	connection, err := client.Dial(created.address, created.tls, created.name, created.password)
	if err != nil {
		return nil, err
	}
	return created, connection.Close()
}

func (database *database) Close() error { return nil }

func (database *database) InitThread(ctx context.Context, _ int, _ int) context.Context {
	connection, err := client.Dial(database.address, database.tls, database.name, database.password)
	if err != nil {
		panic(err)
	}
	return context.WithValue(ctx, connectionKey{}, connection)
}

func (database *database) CleanupThread(ctx context.Context) {
	ctx.Value(connectionKey{}).(*client.Connection).Close()
}

func (database *database) Read(ctx context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	found, _, value, _, err := ctx.Value(connectionKey{}).(*client.Connection).Get(rows.Key(table, key), 0, 0)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, rows.NotFound(key)
	}
	return database.rowCodec.Decode(value, fields)
}

func (database *database) Scan(ctx context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	connection := ctx.Value(connectionKey{}).(*client.Connection)
	cursor := rows.CursorBefore(table, startKey)
	scannedRows := make([]map[string][]byte, 0, count)
	var scanErr error
	for count > 0 {
		more, last, n, err := connection.Scan(rows.TablePrefix(table), client.FlagResume, cursor, count, func(_ []byte, _ uint64, value []byte) {
			if scanErr != nil {
				return
			}
			row, err := database.rowCodec.Decode(value, fields)
			scannedRows = append(scannedRows, row)
			scanErr = err
		})
		if err != nil || scanErr != nil {
			return scannedRows, errors.Join(err, scanErr)
		}
		count -= n
		if !more || n == 0 {
			break
		}
		cursor = append([]byte(nil), last...)
	}
	return scannedRows, nil
}

func (database *database) Update(ctx context.Context, table string, key string, values map[string][]byte) error {
	connection := ctx.Value(connectionKey{}).(*client.Connection)
	encodedKey := rows.Key(table, key)
	row, err := rows.UpdatedRow(database.rowCodec, database.fieldCount, key, values, func() ([]byte, bool, error) {
		found, _, value, _, err := connection.Get(encodedKey, 0, 0)
		return value, found, err
	})
	if err != nil {
		return err
	}
	return connection.Put(encodedKey, row)
}

func (database *database) Insert(ctx context.Context, table string, key string, values map[string][]byte) error {
	row, err := database.rowCodec.Encode(nil, values)
	if err != nil {
		return err
	}
	return ctx.Value(connectionKey{}).(*client.Connection).Put(rows.Key(table, key), row)
}

func (database *database) Delete(ctx context.Context, table string, key string) error {
	return ctx.Value(connectionKey{}).(*client.Connection).Delete(rows.Key(table, key))
}

func init() {
	ycsb.RegisterDBCreator("gologdb", creator{})
}
