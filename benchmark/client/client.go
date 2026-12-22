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

func CountingConnection(c net.Conn, counts *Counts) net.Conn { return countingConnection{c, counts} }

type countingConnection struct {
	net.Conn
	counts *Counts
}

func (c countingConnection) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.counts.Received.Add(int64(n))
	return n, err
}

func (c countingConnection) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.counts.Sent.Add(int64(n))
	return n, err
}

// TLSConfiguration trusts the certificates of one PEM file alone.
func TLSConfiguration(certificateAuthorityFile string) (*tls.Config, error) {
	certificateAuthorityFileContent, err := os.ReadFile(certificateAuthorityFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certificateAuthorityFileContent) {
		return nil, errors.New("no certificate in " + certificateAuthorityFile)
	}
	return &tls.Config{RootCAs: pool}, nil
}

// Connection is one logged-in connection, which one goroutine uses at a time.
type Connection struct {
	c       net.Conn
	r       *bufio.Reader
	request []byte
	reply   []byte
}

// Dial connects, inside TLS when tlsConfiguration is set, and logs in.
func Dial(address string, tlsConfiguration *tls.Config, name, password string) (*Connection, error) {
	return DialCountingBytes(address, tlsConfiguration, name, password, nil)
}

// DialCountingBytes is Dial with counts, which sees the bytes of the connection below TLS.
func DialCountingBytes(address string, tlsConfiguration *tls.Config, name, password string, counts *Counts) (*Connection, error) {
	raw, err := net.Dial("tcp", address)
	if err != nil {
		return nil, err
	}
	var c net.Conn = raw
	if counts != nil {
		c = CountingConnection(raw, counts)
	}
	if tlsConfiguration != nil {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			c.Close()
			return nil, err
		}
		named := tlsConfiguration.Clone()
		named.ServerName = host
		tlsConnection := tls.Client(c, named)
		if err := tlsConnection.Handshake(); err != nil {
			c.Close()
			return nil, err
		}
		c = tlsConnection
	}
	connection := &Connection{c: c, r: bufio.NewReaderSize(c, 64<<10)}
	b := connection.begin(1)
	b = appendBytes(b, []byte(name))
	b = appendBytes(b, []byte(password))
	if _, _, err := connection.Call(b); err != nil {
		c.Close()
		return nil, fmt.Errorf("login: %w", err)
	}
	return connection, nil
}

func (c *Connection) Close() error { return c.c.Close() }

func (c *Connection) begin(operation byte) []byte {
	return append(c.request[:0], 0, 0, 0, 0, operation)
}

func appendBytes(b, v []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

// StatusRefused is the status of a failed condition or a lease that another owner holds.
const StatusRefused = 1

// Call sends a frame that begin started and returns the reply's status and the fields after it.
// The fields stay valid until the next call. A status above StatusRefused is an error.
func (c *Connection) Call(frame []byte) (status byte, fields []byte, err error) {
	c.request = frame
	binary.BigEndian.PutUint32(frame, uint32(len(frame)-4))
	if _, err := c.c.Write(frame); err != nil {
		return 0, nil, err
	}
	var lengthPrefix [4]byte
	if _, err := io.ReadFull(c.r, lengthPrefix[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(lengthPrefix[:]))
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
func (c *Connection) SetCredential(name, password string) error {
	b := appendBytes(appendBytes(c.begin(16), []byte(name)), []byte(password))
	_, _, err := c.Call(b)
	return err
}

// Get returns a key's version and value. A key at the version that the caller holds comes back with its version
// alone, and so does every key under FlagKeysOnly.
func (c *Connection) Get(key []byte, flags byte, held uint64) (found bool, version uint64, value []byte, hasValue bool, err error) {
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
func (c *Connection) MultiGet(keys [][]byte, each func(i int, version uint64, value []byte)) (answered int, err error) {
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
func (c *Connection) Scan(prefix []byte, flags byte, cursor []byte, limit int, each func(key []byte, version uint64, value []byte)) (more bool, last []byte, n int, err error) {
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
	last, err = eachEntry(r[5:], n, flags, each)
	return more, last, n, err
}

// eachEntry returns the last key, which is nil when n is 0.
func eachEntry(r []byte, n int, flags byte, each func(key []byte, version uint64, value []byte)) (last []byte, err error) {
	for i := 0; i < n; i++ {
		var key, value []byte
		if key, r, err = takeBytes(r); err != nil || len(r) < 8 {
			return nil, errShort
		}
		version := binary.BigEndian.Uint64(r)
		r = r[8:]
		if flags&FlagKeysOnly == 0 {
			if value, r, err = takeBytes(r); err != nil {
				return nil, err
			}
		}
		each(key, version, value)
		last = key
	}
	return last, nil
}

// Count returns the number of keys under a prefix.
func (c *Connection) Count(prefix []byte) (uint64, error) {
	b := appendBytes(c.begin(4), prefix)
	b = append(b, 0, 0, 0, 0, 0)
	_, r, err := c.Call(b)
	if err != nil || len(r) < 8 {
		return 0, errors.Join(err, errShort)
	}
	return binary.BigEndian.Uint64(r), nil
}

// CountByDelimiter returns the number of groups of the keys under a prefix, grouped through a delimiter byte.
func (c *Connection) CountByDelimiter(prefix []byte, delimiter byte) (groups int, err error) {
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

func (c *Connection) Put(key, value []byte) error {
	_, _, err := c.Call(appendBytes(appendBytes(c.begin(5), key), value))
	return err
}

func (c *Connection) Delete(key []byte) error {
	_, _, err := c.Call(appendBytes(c.begin(6), key))
	return err
}

// Condition is a transaction's condition. A condition holds for the key at Version, or for an absent key when
// Absent is set. With OnRange it holds while every key from Key up to the non-empty End keeps the version it had at
// the sequence number Since. With OnValue it holds while the key holds Value.
type Condition struct {
	Key     []byte
	Absent  bool
	Version uint64
	OnRange bool
	End     []byte
	Since   uint64
	OnValue bool
	Value   []byte
}

// Effect is a transaction's effect: Type 0 puts Value, 1 deletes, and 2 adds Amount to a counter.
type Effect struct {
	Type   byte
	Key    []byte
	Value  []byte
	Amount int64
}

// Transaction returns false when a condition failed.
func (c *Connection) Transaction(conditions []Condition, effects []Effect) (applied bool, err error) {
	b := binary.BigEndian.AppendUint32(c.begin(7), uint32(len(conditions)))
	for _, cond := range conditions {
		b = appendBytes(b, cond.Key)
		switch {
		case cond.OnRange:
			b = binary.BigEndian.AppendUint64(append(b, 2), cond.Since)
			b = appendBytes(b, cond.End)
		case cond.OnValue:
			b = appendBytes(binary.BigEndian.AppendUint64(append(b, 3), 0), cond.Value)
		case cond.Absent:
			b = binary.BigEndian.AppendUint64(append(b, 1), 0)
		default:
			b = binary.BigEndian.AppendUint64(append(b, 0), cond.Version)
		}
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
func (c *Connection) Lease(key, owner []byte, milliseconds uint64) (taken bool, err error) {
	b := appendBytes(appendBytes(c.begin(8), key), owner)
	b = binary.BigEndian.AppendUint64(b, milliseconds)
	status, _, err := c.Call(b)
	return status == 0, err
}

// RangeScan sends one range scan request from start up to but not including the non-empty key end.
// It returns the sequence number of the state that the reply reads, whether more keys follow, and the entries'
// count.
func (c *Connection) RangeScan(start, end []byte, flags byte, cursor []byte, limit int, each func(key []byte, version uint64, value []byte)) (sequence uint64, more bool, n int, err error) {
	b := appendBytes(appendBytes(c.begin(9), start), end)
	b = append(b, flags)
	b = appendBytes(b, cursor)
	b = binary.BigEndian.AppendUint32(b, uint32(limit))
	_, r, err := c.Call(b)
	if err != nil {
		return 0, false, 0, err
	}
	if len(r) < 13 {
		return 0, false, 0, errShort
	}
	sequence, more, n = binary.BigEndian.Uint64(r), r[8] == 1, int(binary.BigEndian.Uint32(r[9:]))
	_, err = eachEntry(r[13:], n, flags, each)
	return sequence, more, n, err
}

// RangeDelete deletes up to limit keys from start up to but not including the non-empty key end, and returns how many it deleted.
func (c *Connection) RangeDelete(start, end []byte, limit int) (deleted uint64, more bool, err error) {
	b := binary.BigEndian.AppendUint32(appendBytes(appendBytes(c.begin(10), start), end), uint32(limit))
	_, r, err := c.Call(b)
	if err != nil {
		return 0, false, err
	}
	if len(r) < 17 {
		return 0, false, errShort
	}
	return binary.BigEndian.Uint64(r[8:]), r[16] == 1, nil
}

// Sequence returns the sequence number of the last commit that the server's state includes.
func (c *Connection) Sequence() (uint64, error) {
	_, r, err := c.Call(c.begin(11))
	if err != nil {
		return 0, err
	}
	if len(r) < 8 {
		return 0, errShort
	}
	return binary.BigEndian.Uint64(r), nil
}

// Previous is the value that a key held just before a write.
type Previous struct {
	Held    bool
	Version uint64
	Value   []byte
}

// PutReturningPrevious puts the value, and returns the new version and what the key held before.
func (c *Connection) PutReturningPrevious(key, value []byte) (version uint64, previous Previous, err error) {
	return c.returningPrevious(appendBytes(appendBytes(c.begin(12), key), value))
}

// DeleteReturningPrevious deletes the key, and returns the write's sequence number and what the key held before.
func (c *Connection) DeleteReturningPrevious(key []byte) (sequence uint64, previous Previous, err error) {
	return c.returningPrevious(appendBytes(c.begin(13), key))
}

// returningPrevious sends a write of operation 12 or 13 and returns the number that its reply starts with and the previous value.
func (c *Connection) returningPrevious(frame []byte) (number uint64, previous Previous, err error) {
	_, r, err := c.Call(frame)
	if err != nil {
		return 0, Previous{}, err
	}
	if len(r) < 8 {
		return 0, Previous{}, errShort
	}
	number = binary.BigEndian.Uint64(r)
	r = r[8:]
	if len(r) < 1 {
		return 0, Previous{}, errShort
	}
	if r[0] == 0 {
		return number, Previous{}, nil
	}
	if len(r) < 9 {
		return 0, Previous{}, errShort
	}
	value, _, err := takeBytes(r[9:])
	return number, Previous{Held: true, Version: binary.BigEndian.Uint64(r[1:]), Value: value}, err
}
