// Package gologdb is a go-ycsb binding for gologdb's protocol version 1.
package gologdb

import (
	"context"
	"crypto/tls"
	"os"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
	"github.com/pingcap/go-ycsb/pkg/ycsb"

	"GoLogDB/benchmark/ycsb/rows"
	"GoLogDB/client"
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
	connection, err := client.Dialer{TLS: created.tls}.Dial(created.address, created.name, created.password)
	if err != nil {
		return nil, err
	}
	return created, connection.Close()
}

func (database *database) Close() error { return nil }

func (database *database) InitThread(ctx context.Context, _ int, _ int) context.Context {
	connection, err := client.Dialer{TLS: database.tls}.Dial(database.address, database.name, database.password)
	if err != nil {
		panic(err)
	}
	return context.WithValue(ctx, connectionKey{}, connection)
}

func (database *database) CleanupThread(ctx context.Context) {
	ctx.Value(connectionKey{}).(*client.Client).Close()
}

func (database *database) Read(ctx context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	entry, found, err := ctx.Value(connectionKey{}).(*client.Client).Get(rows.Key(table, key))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, rows.NotFound(key)
	}
	return database.rowCodec.Decode(entry.Value, fields)
}

func (database *database) Scan(ctx context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	connection := ctx.Value(connectionKey{}).(*client.Client)
	cursor := rows.CursorBefore(table, startKey)
	scannedRows := make([]map[string][]byte, 0, count)
	for entry, err := range connection.Scan(rows.TablePrefix(table), client.ScanOptions{Cursor: &cursor, Limit: new(uint32(count))}) {
		if err != nil {
			return scannedRows, err
		}
		row, err := database.rowCodec.Decode(entry.Value, fields)
		if err != nil {
			return scannedRows, err
		}
		scannedRows = append(scannedRows, row)
	}
	return scannedRows, nil
}

func (database *database) Update(ctx context.Context, table string, key string, values map[string][]byte) error {
	connection := ctx.Value(connectionKey{}).(*client.Client)
	encodedKey := rows.Key(table, key)
	row, err := rows.UpdatedRow(database.rowCodec, database.fieldCount, key, values, func() ([]byte, bool, error) {
		entry, found, err := connection.Get(encodedKey)
		return entry.Value, found, err
	})
	if err != nil {
		return err
	}
	_, err = connection.Put(encodedKey, row)
	return err
}

func (database *database) Insert(ctx context.Context, table string, key string, values map[string][]byte) error {
	row, err := database.rowCodec.Encode(nil, values)
	if err != nil {
		return err
	}
	_, err = ctx.Value(connectionKey{}).(*client.Client).Put(rows.Key(table, key), row)
	return err
}

func (database *database) Delete(ctx context.Context, table string, key string) error {
	_, err := ctx.Value(connectionKey{}).(*client.Client).Delete(rows.Key(table, key))
	return err
}

func init() {
	ycsb.RegisterDBCreator("gologdb", creator{})
}
