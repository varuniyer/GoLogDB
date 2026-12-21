// Package client is a Go client of a gologdb server by docs/protocol.md. It counts the bytes of its connection.
package client

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
)

// Counts holds the bytes that the connections of one client set moved.
type Counts struct {
	Sent, Received atomic.Int64
}

func CountConn(c net.Conn, counts *Counts) net.Conn { return countingConn{c, counts} }

type countingConn struct {
	net.Conn
	counts *Counts
}

func (c countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.counts.Received.Add(int64(n))
	return n, err
}

func (c countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.counts.Sent.Add(int64(n))
	return n, err
}

// TLSConfig trusts the certificates of one PEM file alone.
func TLSConfig(caFile string) (*tls.Config, error) {
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("no certificate in " + caFile)
	}
	return &tls.Config{RootCAs: pool}, nil
}

// Conn is one logged-in connection, which one goroutine uses at a time.
type Conn struct {
	c       net.Conn
	r       *bufio.Reader
	request []byte
	reply   []byte
}

// Dial connects, inside TLS when cfg is set, and logs in.
func Dial(addr string, cfg *tls.Config, name, password string) (*Conn, error) {
	return DialCounting(addr, cfg, name, password, nil)
}

// DialCounting is Dial with counts, which sees the bytes of the connection below TLS.
func DialCounting(addr string, cfg *tls.Config, name, password string, counts *Counts) (*Conn, error) {
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	var c net.Conn = raw
	if counts != nil {
		c = CountConn(raw, counts)
	}
	if cfg != nil {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			c.Close()
			return nil, err
		}
		named := cfg.Clone()
		named.ServerName = host
		tc := tls.Client(c, named)
		if err := tc.Handshake(); err != nil {
			c.Close()
			return nil, err
		}
		c = tc
	}
	cn := &Conn{c: c, r: bufio.NewReaderSize(c, 64<<10)}
	b := cn.begin(1)
	b = appendBytes(b, []byte(name))
	b = appendBytes(b, []byte(password))
	if _, _, err := cn.Call(b); err != nil {
		c.Close()
		return nil, fmt.Errorf("login: %w", err)
	}
	return cn, nil
}

func (c *Conn) Close() error { return c.c.Close() }

func (c *Conn) begin(op byte) []byte { return append(c.request[:0], 0, 0, 0, 0, op) }

func appendBytes(b, v []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

// StatusRefused is the status of a failed condition or a lease that another owner holds.
const StatusRefused = 1

// Call sends a frame that begin started and returns the reply's status and the fields after it.
// The fields stay valid until the next call. A status above StatusRefused is an error.
func (c *Conn) Call(frame []byte) (status byte, fields []byte, err error) {
	c.request = frame
	binary.BigEndian.PutUint32(frame, uint32(len(frame)-4))
	if _, err := c.c.Write(frame); err != nil {
		return 0, nil, err
	}
	var head [4]byte
	if _, err := io.ReadFull(c.r, head[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(head[:]))
	if cap(c.reply) < n {
		c.reply = make([]byte, n)
	}
	c.reply = c.reply[:n]
	if _, err := io.ReadFull(c.r, c.reply); err != nil {
		return 0, nil, err
	}
	if n == 0 {
		return 0, nil, errors.New("empty reply")
	}
	if c.reply[0] > StatusRefused {
		return 0, nil, fmt.Errorf("status %d %s", c.reply[0], c.reply[1:])
	}
	return c.reply[0], c.reply[1:], nil
}

var errShort = errors.New("short reply")

func takeBytes(b []byte) (v, rest []byte, err error) {
	if len(b) < 4 {
		return nil, nil, errShort
	}
	n := int(binary.BigEndian.Uint32(b))
	if len(b)-4 < n {
		return nil, nil, errShort
	}
	return b[4 : 4+n], b[4+n:], nil
}

// SetCredential is the administrative operation 16.
func (c *Conn) SetCredential(name, password string) error {
	b := appendBytes(appendBytes(c.begin(16), []byte(name)), []byte(password))
	_, _, err := c.Call(b)
	return err
}

// Get returns a key's version and value. A key at the version that the caller holds comes back with its version
// alone, and so does every key under FlagKeysOnly.
func (c *Conn) Get(key []byte, flags byte, held uint64) (found bool, version uint64, value []byte, hasValue bool, err error) {
	b := appendBytes(c.begin(1), key)
	b = append(b, flags)
	b = binary.BigEndian.AppendUint64(b, held)
	_, r, err := c.Call(b)
	if err != nil {
		return false, 0, nil, false, err
	}
	if len(r) < 1 {
		return false, 0, nil, false, errShort
	}
	if r[0] == 0 {
		return false, 0, nil, false, nil
	}
	if len(r) < 10 {
		return false, 0, nil, false, errShort
	}
	version = binary.BigEndian.Uint64(r[1:])
	if r[9] != 1 {
		return true, version, nil, false, nil
	}
	value, _, err = takeBytes(r[10:])
	return true, version, value, true, err
}

// MultiGet returns the number of keys the server answered and, for each, whether the project has it. The
// callback gets each present key's index, version, and value.
func (c *Conn) MultiGet(keys [][]byte, each func(i int, version uint64, value []byte)) (answered int, err error) {
	b := binary.BigEndian.AppendUint32(c.begin(2), uint32(len(keys)))
	for _, k := range keys {
		b = appendBytes(b, k)
	}
	_, r, err := c.Call(b)
	if err != nil {
		return 0, err
	}
	if len(r) < 5 {
		return 0, errShort
	}
	n := int(binary.BigEndian.Uint32(r[1:]))
	r = r[5:]
	for i := 0; i < n; i++ {
		if len(r) < 1 {
			return 0, errShort
		}
		present := r[0] == 1
		r = r[1:]
		if !present {
			continue
		}
		if len(r) < 8 {
			return 0, errShort
		}
		version := binary.BigEndian.Uint64(r)
		var v []byte
		if v, r, err = takeBytes(r[8:]); err != nil {
			return 0, err
		}
		each(i, version, v)
	}
	return n, nil
}

// FlagKeysOnly leaves the value out of a Get or a Scan, FlagReverse scans from the last key, and FlagResume
// continues a Scan after its cursor.
const (
	FlagKeysOnly = 1
	FlagReverse  = 2
	FlagResume   = 4
)

// Scan sends one scan request and calls each for its entries. It returns whether more keys follow and the last key.
func (c *Conn) Scan(prefix []byte, flags byte, cursor []byte, limit int, each func(key []byte, version uint64, value []byte)) (more bool, last []byte, n int, err error) {
	b := appendBytes(c.begin(3), prefix)
	b = append(b, flags)
	b = appendBytes(b, cursor)
	b = binary.BigEndian.AppendUint32(b, uint32(limit))
	_, r, err := c.Call(b)
	if err != nil {
		return false, nil, 0, err
	}
	if len(r) < 5 {
		return false, nil, 0, errShort
	}
	more, n = r[0] == 1, int(binary.BigEndian.Uint32(r[1:]))
	r = r[5:]
	for i := 0; i < n; i++ {
		var key, value []byte
		if key, r, err = takeBytes(r); err != nil || len(r) < 8 {
			return false, nil, 0, errShort
		}
		version := binary.BigEndian.Uint64(r)
		r = r[8:]
		if flags&FlagKeysOnly == 0 {
			if value, r, err = takeBytes(r); err != nil {
				return false, nil, 0, err
			}
		}
		each(key, version, value)
		last = key
	}
	return more, last, n, nil
}

// Count returns the number of keys under a prefix.
func (c *Conn) Count(prefix []byte) (uint64, error) {
	b := appendBytes(c.begin(4), prefix)
	b = append(b, 0, 0, 0, 0, 0)
	_, r, err := c.Call(b)
	if err != nil || len(r) < 8 {
		return 0, errors.Join(err, errShort)
	}
	return binary.BigEndian.Uint64(r), nil
}

// CountByDelimiter returns the number of groups of the keys under a prefix, grouped through a delimiter byte.
func (c *Conn) CountByDelimiter(prefix []byte, delimiter byte) (groups int, err error) {
	b := appendBytes(c.begin(4), prefix)
	b = append(b, 1)
	b = binary.BigEndian.AppendUint32(b, uint32(delimiter))
	_, r, err := c.Call(b)
	if err != nil {
		return 0, err
	}
	if len(r) < 4 {
		return 0, errShort
	}
	return int(binary.BigEndian.Uint32(r)), nil
}

func (c *Conn) Put(key, value []byte) error {
	_, _, err := c.Call(appendBytes(appendBytes(c.begin(5), key), value))
	return err
}

func (c *Conn) Delete(key []byte) error {
	_, _, err := c.Call(appendBytes(c.begin(6), key))
	return err
}

// Condition is a transaction's condition: the key at a version, or absent.
type Condition struct {
	Key     []byte
	Absent  bool
	Version uint64
}

// Effect is a transaction's effect: Type 0 puts Value, 1 deletes, and 2 adds Amount to a counter.
type Effect struct {
	Type   byte
	Key    []byte
	Value  []byte
	Amount int64
}

// Transaction returns false when a condition failed.
func (c *Conn) Transaction(conditions []Condition, effects []Effect) (applied bool, err error) {
	b := binary.BigEndian.AppendUint32(c.begin(7), uint32(len(conditions)))
	for _, cond := range conditions {
		b = appendBytes(b, cond.Key)
		if cond.Absent {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		b = binary.BigEndian.AppendUint64(b, cond.Version)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(effects)))
	for _, e := range effects {
		b = appendBytes(append(b, e.Type), e.Key)
		switch e.Type {
		case 0:
			b = appendBytes(b, e.Value)
		case 2:
			b = binary.BigEndian.AppendUint64(b, uint64(e.Amount))
		}
	}
	status, _, err := c.Call(b)
	return status == 0, err
}

// Lease returns whether the owner holds the key's lease afterward.
func (c *Conn) Lease(key, owner []byte, milliseconds uint64) (taken bool, err error) {
	b := appendBytes(appendBytes(c.begin(8), key), owner)
	b = binary.BigEndian.AppendUint64(b, milliseconds)
	status, _, err := c.Call(b)
	return status == 0, err
}
