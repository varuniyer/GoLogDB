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

	"gologdb/benchmark/client"
	"gologdb/benchmark/ycsb/rows"
)

type db struct {
	address, name, password string
	tls                     *tls.Config
	fieldCount              int
	r                       *util.RowCodec
}

type creator struct{}

type connKey struct{}

func (creator) Create(p *properties.Properties) (ycsb.DB, error) {
	d := &db{address: p.GetString("gologdb.address", "127.0.0.1:7001"), name: p.GetString("gologdb.name", "ycsb"),
		fieldCount: int(p.GetInt64(prop.FieldCount, prop.FieldCountDefault)), r: util.NewRowCodec(p)}
	if certificateAuthorityFile := p.GetString("gologdb.certificate_authority_file", ""); certificateAuthorityFile != "" {
		var err error
		if d.tls, err = client.TLSConfig(certificateAuthorityFile); err != nil {
			return nil, err
		}
	}
	if file := p.GetString("gologdb.password_file", ""); file != "" {
		password, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		d.password = string(password)
	}
	// The first login of a credential derives a key, so one login completes before the threads' logins.
	c, err := client.Dial(d.address, d.tls, d.name, d.password)
	if err != nil {
		return nil, err
	}
	return d, c.Close()
}

func (d *db) Close() error { return nil }

func (d *db) InitThread(ctx context.Context, _ int, _ int) context.Context {
	c, err := client.Dial(d.address, d.tls, d.name, d.password)
	if err != nil {
		panic(err)
	}
	return context.WithValue(ctx, connKey{}, c)
}

func (d *db) CleanupThread(ctx context.Context) {
	ctx.Value(connKey{}).(*client.Conn).Close()
}

func (d *db) Read(ctx context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	found, _, value, _, err := ctx.Value(connKey{}).(*client.Conn).Get(rows.Key(table, key), 0, 0)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, rows.NotFound(key)
	}
	return d.r.Decode(value, fields)
}

func (d *db) Scan(ctx context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	c := ctx.Value(connKey{}).(*client.Conn)
	cursor := rows.CursorBefore(table, startKey)
	res := make([]map[string][]byte, 0, count)
	var scanErr error
	for count > 0 {
		more, last, n, err := c.Scan(rows.TablePrefix(table), client.FlagResume, cursor, count, func(_ []byte, _ uint64, value []byte) {
			if scanErr != nil {
				return
			}
			m, err := d.r.Decode(value, fields)
			res = append(res, m)
			scanErr = err
		})
		if err != nil || scanErr != nil {
			return res, errors.Join(err, scanErr)
		}
		count -= n
		if !more || n == 0 {
			break
		}
		cursor = append([]byte(nil), last...)
	}
	return res, nil
}

func (d *db) Update(ctx context.Context, table string, key string, values map[string][]byte) error {
	c := ctx.Value(connKey{}).(*client.Conn)
	k := rows.Key(table, key)
	row, err := rows.UpdatedRow(d.r, d.fieldCount, key, values, func() ([]byte, bool, error) {
		found, _, value, _, err := c.Get(k, 0, 0)
		return value, found, err
	})
	if err != nil {
		return err
	}
	return c.Put(k, row)
}

func (d *db) Insert(ctx context.Context, table string, key string, values map[string][]byte) error {
	row, err := d.r.Encode(nil, values)
	if err != nil {
		return err
	}
	return ctx.Value(connKey{}).(*client.Conn).Put(rows.Key(table, key), row)
}

func (d *db) Delete(ctx context.Context, table string, key string) error {
	return ctx.Value(connKey{}).(*client.Conn).Delete(rows.Key(table, key))
}

func init() {
	ycsb.RegisterDBCreator("gologdb", creator{})
}
