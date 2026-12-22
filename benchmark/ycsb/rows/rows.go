// Package rows holds the key layout that the gologdb bindings share.
package rows

import (
	"fmt"

	"github.com/pingcap/go-ycsb/pkg/util"
)

// TablePrefix ends in "/", so the keys of one table never match the prefix of another table whose name starts with the same text.
func TablePrefix(table string) []byte { return []byte(table + "/") }

// Key is the store key of a row, which starts with its table.
func Key(table, key string) []byte { return append(TablePrefix(table), key...) }

// CursorBefore returns the resume cursor that makes a scan start at startKey. It is the greatest text below
// startKey among keys whose bytes are all under 0xff, which the workload's keys are.
func CursorBefore(table, startKey string) []byte {
	cursor := Key(table, startKey)
	cursor[len(cursor)-1]--
	return append(cursor, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)
}

// UpdatedRow returns the row that an update stores. It is the encoding of the values when they hold every field,
// and otherwise the row that read returns with the given fields replaced. The store applies it whatever version the read saw.
func UpdatedRow(codec *util.RowCodec, fieldCount int, key string, values map[string][]byte, read func() (value []byte, found bool, err error)) ([]byte, error) {
	if len(values) < fieldCount {
		value, found, err := read()
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, NotFound(key)
		}
		data, err := codec.Decode(value, nil)
		if err != nil {
			return nil, err
		}
		for field, suppliedValue := range values {
			data[field] = suppliedValue
		}
		values = data
	}
	return codec.Encode(nil, values)
}

// NotFound is the error for a row that a read or an update finds missing.
func NotFound(key string) error { return fmt.Errorf("key not found: %s", key) }
