// Package gologdb is a go-ycsb binding for gologdb's protocol version 1.
package gologdb

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
	"github.com/pingcap/go-ycsb/pkg/ycsb"

	"gologdb/benchmark/client"
)

type db struct {
	addr, name, password string
	tls                  *tls.Config
	fieldCount           int
	r                    *util.RowCodec
}

type creator struct{}

type connKey struct{}

func (creator) Create(p *properties.Properties) (ycsb.DB, error) {
	d := &db{addr: p.GetString("gologdb.addr", "127.0.0.1:7001"), name: p.GetString("gologdb.name", "ycsb"),
		fieldCount: int(p.GetInt64(prop.FieldCount, prop.FieldCountDefault)), r: util.NewRowCodec(p)}
	if ca := p.GetString("gologdb.ca", ""); ca != "" {
		var err error
		if d.tls, err = client.TLSConfig(ca); err != nil {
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
	c, err := client.Dial(d.addr, d.tls, d.name, d.password)
	if err != nil {
		return nil, err
	}
	return d, c.Close()
}

func (d *db) Close() error { return nil }

func (d *db) InitThread(ctx context.Context, _ int, _ int) context.Context {
	c, err := client.Dial(d.addr, d.tls, d.name, d.password)
	if err != nil {
		panic(err)
	}
	return context.WithValue(ctx, connKey{}, c)
}

func (d *db) CleanupThread(ctx context.Context) {
	ctx.Value(connKey{}).(*client.Conn).Close()
}

func rowKey(table, key string) []byte { return []byte(table + "/" + key) }

func (d *db) Read(ctx context.Context, table string, key string, fields []string) (map[string][]byte, error) {
	found, _, value, _, err := ctx.Value(connKey{}).(*client.Conn).Get(rowKey(table, key), 0, 0)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("key not found: %s", key)
	}
	return d.r.Decode(value, fields)
}

// Scan returns the count records from startKey on. The cursor is the greatest text below startKey
// among keys whose bytes are all under 0xff, which the workload's keys are, so the scan includes startKey.
func (d *db) Scan(ctx context.Context, table string, startKey string, count int, fields []string) ([]map[string][]byte, error) {
	c := ctx.Value(connKey{}).(*client.Conn)
	cursor := rowKey(table, startKey)
	cursor[len(cursor)-1]--
	cursor = append(cursor, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)
	res := make([]map[string][]byte, 0, count)
	var scanErr error
	for count > 0 {
		more, last, n, err := c.Scan([]byte(table+"/"), client.FlagResume, cursor, count, func(_ []byte, _ uint64, value []byte) {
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

// Update puts the whole record when the values hold every field, and otherwise gets the record,
// replaces the given fields, and puts it, without a condition on the version it read.
func (d *db) Update(ctx context.Context, table string, key string, values map[string][]byte) error {
	c := ctx.Value(connKey{}).(*client.Conn)
	k := rowKey(table, key)
	if len(values) < d.fieldCount {
		found, _, value, _, err := c.Get(k, 0, 0)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("key not found: %s", key)
		}
		data, err := d.r.Decode(value, nil)
		if err != nil {
			return err
		}
		for field, v := range values {
			data[field] = v
		}
		values = data
	}
	row, err := d.r.Encode(nil, values)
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
	return ctx.Value(connKey{}).(*client.Conn).Put(rowKey(table, key), row)
}

func (d *db) Delete(ctx context.Context, table string, key string) error {
	return ctx.Value(connKey{}).(*client.Conn).Delete(rowKey(table, key))
}

func init() {
	ycsb.RegisterDBCreator("gologdb", creator{})
}
