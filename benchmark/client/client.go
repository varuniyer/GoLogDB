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

func CountingConnection(networkConnection net.Conn, counts *Counts) net.Conn {
	return countingConnection{networkConnection, counts}
}

type countingConnection struct {
	net.Conn
	counts *Counts
}

func (counting countingConnection) Read(payload []byte) (int, error) {
	n, err := counting.Conn.Read(payload)
	counting.counts.Received.Add(int64(n))
	return n, err
}

func (counting countingConnection) Write(payload []byte) (int, error) {
	n, err := counting.Conn.Write(payload)
	counting.counts.Sent.Add(int64(n))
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
	var networkConnection net.Conn = raw
	if counts != nil {
		networkConnection = CountingConnection(raw, counts)
	}
	if tlsConfiguration != nil {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			networkConnection.Close()
			return nil, err
		}
		named := tlsConfiguration.Clone()
		named.ServerName = host
		tlsConnection := tls.Client(networkConnection, named)
		if err := tlsConnection.Handshake(); err != nil {
			networkConnection.Close()
			return nil, err
		}
		networkConnection = tlsConnection
	}
	connection := &Connection{c: networkConnection, r: bufio.NewReaderSize(networkConnection, 64<<10)}
	buffer := connection.begin(1)
	buffer = appendBytes(buffer, []byte(name))
	buffer = appendBytes(buffer, []byte(password))
	if _, _, err := connection.Call(buffer); err != nil {
		networkConnection.Close()
		return nil, fmt.Errorf("login: %w", err)
	}
	return connection, nil
}

func (connection *Connection) Close() error { return connection.c.Close() }

func (connection *Connection) begin(operation byte) []byte {
	return append(connection.request[:0], 0, 0, 0, 0, operation)
}

func appendBytes(buffer, data []byte) []byte {
	buffer = binary.BigEndian.AppendUint32(buffer, uint32(len(data)))
	return append(buffer, data...)
}

// StatusRefused is the status of a failed condition or a lease that another owner holds.
const StatusRefused = 1

// Call sends a frame that begin started and returns the reply's status and the fields after it.
// The fields stay valid until the next call. A status above StatusRefused is an error.
func (connection *Connection) Call(frame []byte) (status byte, fields []byte, err error) {
	connection.request = frame
	binary.BigEndian.PutUint32(frame, uint32(len(frame)-4))
	if _, err := connection.c.Write(frame); err != nil {
		return 0, nil, err
	}
	var lengthPrefix [4]byte
	if _, err := io.ReadFull(connection.r, lengthPrefix[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(lengthPrefix[:]))
	if cap(connection.reply) < n {
		connection.reply = make([]byte, n)
	}
	connection.reply = connection.reply[:n]
	if _, err := io.ReadFull(connection.r, connection.reply); err != nil {
		return 0, nil, err
	}
	if n == 0 {
		return 0, nil, errors.New("empty reply")
	}
	if connection.reply[0] > StatusRefused {
		return 0, nil, fmt.Errorf("status %d %s", connection.reply[0], connection.reply[1:])
	}
	return connection.reply[0], connection.reply[1:], nil
}

var errShort = errors.New("short reply")

func takeBytes(buffer []byte) (value, rest []byte, err error) {
	if len(buffer) < 4 {
		return nil, nil, errShort
	}
	n := int(binary.BigEndian.Uint32(buffer))
	if len(buffer)-4 < n {
		return nil, nil, errShort
	}
	return buffer[4 : 4+n], buffer[4+n:], nil
}

// SetCredential is the administrative operation 16.
func (connection *Connection) SetCredential(name, password string) error {
	buffer := appendBytes(appendBytes(connection.begin(16), []byte(name)), []byte(password))
	_, _, err := connection.Call(buffer)
	return err
}

// Get returns a key's version and value. A key at the version that the caller holds comes back with its version
// alone, and so does every key under FlagKeysOnly.
func (connection *Connection) Get(key []byte, flags byte, held uint64) (found bool, version uint64, value []byte, hasValue bool, err error) {
	buffer := appendBytes(connection.begin(1), key)
	buffer = append(buffer, flags)
	buffer = binary.BigEndian.AppendUint64(buffer, held)
	_, response, err := connection.Call(buffer)
	if err != nil {
		return false, 0, nil, false, err
	}
	if len(response) < 1 {
		return false, 0, nil, false, errShort
	}
	if response[0] == 0 {
		return false, 0, nil, false, nil
	}
	if len(response) < 10 {
		return false, 0, nil, false, errShort
	}
	version = binary.BigEndian.Uint64(response[1:])
	if response[9] != 1 {
		return true, version, nil, false, nil
	}
	value, _, err = takeBytes(response[10:])
	return true, version, value, true, err
}

// MultiGet returns the number of keys the server answered and, for each, whether the project has it. The
// callback gets each present key's index, version, and value.
func (connection *Connection) MultiGet(keys [][]byte, each func(i int, version uint64, value []byte)) (answered int, err error) {
	buffer := binary.BigEndian.AppendUint32(connection.begin(2), uint32(len(keys)))
	for _, key := range keys {
		buffer = appendBytes(buffer, key)
	}
	_, response, err := connection.Call(buffer)
	if err != nil {
		return 0, err
	}
	if len(response) < 5 {
		return 0, errShort
	}
	n := int(binary.BigEndian.Uint32(response[1:]))
	response = response[5:]
	for i := 0; i < n; i++ {
		if len(response) < 1 {
			return 0, errShort
		}
		present := response[0] == 1
		response = response[1:]
		if !present {
			continue
		}
		if len(response) < 8 {
			return 0, errShort
		}
		version := binary.BigEndian.Uint64(response)
		var value []byte
		if value, response, err = takeBytes(response[8:]); err != nil {
			return 0, err
		}
		each(i, version, value)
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
func (connection *Connection) Scan(prefix []byte, flags byte, cursor []byte, limit int, each func(key []byte, version uint64, value []byte)) (more bool, last []byte, n int, err error) {
	buffer := appendBytes(connection.begin(3), prefix)
	buffer = append(buffer, flags)
	buffer = appendBytes(buffer, cursor)
	buffer = binary.BigEndian.AppendUint32(buffer, uint32(limit))
	_, response, err := connection.Call(buffer)
	if err != nil {
		return false, nil, 0, err
	}
	if len(response) < 5 {
		return false, nil, 0, errShort
	}
	more, n = response[0] == 1, int(binary.BigEndian.Uint32(response[1:]))
	last, err = eachEntry(response[5:], n, flags, each)
	return more, last, n, err
}

// eachEntry returns the last key, which is nil when n is 0.
func eachEntry(response []byte, n int, flags byte, each func(key []byte, version uint64, value []byte)) (last []byte, err error) {
	for i := 0; i < n; i++ {
		var key, value []byte
		if key, response, err = takeBytes(response); err != nil || len(response) < 8 {
			return nil, errShort
		}
		version := binary.BigEndian.Uint64(response)
		response = response[8:]
		if flags&FlagKeysOnly == 0 {
			if value, response, err = takeBytes(response); err != nil {
				return nil, err
			}
		}
		each(key, version, value)
		last = key
	}
	return last, nil
}

// Count returns the number of keys under a prefix.
func (connection *Connection) Count(prefix []byte) (uint64, error) {
	buffer := appendBytes(connection.begin(4), prefix)
	buffer = append(buffer, 0, 0, 0, 0, 0)
	_, response, err := connection.Call(buffer)
	if err != nil || len(response) < 8 {
		return 0, errors.Join(err, errShort)
	}
	return binary.BigEndian.Uint64(response), nil
}

// CountByDelimiter returns the number of groups of the keys under a prefix, grouped through a delimiter byte.
func (connection *Connection) CountByDelimiter(prefix []byte, delimiter byte) (groups int, err error) {
	buffer := appendBytes(connection.begin(4), prefix)
	buffer = append(buffer, 1)
	buffer = binary.BigEndian.AppendUint32(buffer, uint32(delimiter))
	_, response, err := connection.Call(buffer)
	if err != nil {
		return 0, err
	}
	if len(response) < 4 {
		return 0, errShort
	}
	return int(binary.BigEndian.Uint32(response)), nil
}

func (connection *Connection) Put(key, value []byte) error {
	_, _, err := connection.Call(appendBytes(appendBytes(connection.begin(5), key), value))
	return err
}

func (connection *Connection) Delete(key []byte) error {
	_, _, err := connection.Call(appendBytes(connection.begin(6), key))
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
func (connection *Connection) Transaction(conditions []Condition, effects []Effect) (applied bool, err error) {
	buffer := binary.BigEndian.AppendUint32(connection.begin(7), uint32(len(conditions)))
	for _, cond := range conditions {
		buffer = appendBytes(buffer, cond.Key)
		switch {
		case cond.OnRange:
			buffer = binary.BigEndian.AppendUint64(append(buffer, 2), cond.Since)
			buffer = appendBytes(buffer, cond.End)
		case cond.OnValue:
			buffer = appendBytes(binary.BigEndian.AppendUint64(append(buffer, 3), 0), cond.Value)
		case cond.Absent:
			buffer = binary.BigEndian.AppendUint64(append(buffer, 1), 0)
		default:
			buffer = binary.BigEndian.AppendUint64(append(buffer, 0), cond.Version)
		}
	}
	buffer = binary.BigEndian.AppendUint32(buffer, uint32(len(effects)))
	for _, effect := range effects {
		buffer = appendBytes(append(buffer, effect.Type), effect.Key)
		switch effect.Type {
		case 0:
			buffer = appendBytes(buffer, effect.Value)
		case 2:
			buffer = binary.BigEndian.AppendUint64(buffer, uint64(effect.Amount))
		}
	}
	status, _, err := connection.Call(buffer)
	return status == 0, err
}

// Lease returns whether the owner holds the key's lease afterward.
func (connection *Connection) Lease(key, owner []byte, milliseconds uint64) (taken bool, err error) {
	buffer := appendBytes(appendBytes(connection.begin(8), key), owner)
	buffer = binary.BigEndian.AppendUint64(buffer, milliseconds)
	status, _, err := connection.Call(buffer)
	return status == 0, err
}

// RangeScan sends one range scan request from start up to but not including the non-empty key end.
// It returns the sequence number of the state that the reply reads, whether more keys follow, and the entries'
// count.
func (connection *Connection) RangeScan(start, end []byte, flags byte, cursor []byte, limit int, each func(key []byte, version uint64, value []byte)) (sequence uint64, more bool, n int, err error) {
	buffer := appendBytes(appendBytes(connection.begin(9), start), end)
	buffer = append(buffer, flags)
	buffer = appendBytes(buffer, cursor)
	buffer = binary.BigEndian.AppendUint32(buffer, uint32(limit))
	_, response, err := connection.Call(buffer)
	if err != nil {
		return 0, false, 0, err
	}
	if len(response) < 13 {
		return 0, false, 0, errShort
	}
	sequence, more, n = binary.BigEndian.Uint64(response), response[8] == 1, int(binary.BigEndian.Uint32(response[9:]))
	_, err = eachEntry(response[13:], n, flags, each)
	return sequence, more, n, err
}

// RangeDelete deletes up to limit keys from start up to but not including the non-empty key end, and returns how many it deleted.
func (connection *Connection) RangeDelete(start, end []byte, limit int) (deleted uint64, more bool, err error) {
	buffer := binary.BigEndian.AppendUint32(appendBytes(appendBytes(connection.begin(10), start), end), uint32(limit))
	_, response, err := connection.Call(buffer)
	if err != nil {
		return 0, false, err
	}
	if len(response) < 17 {
		return 0, false, errShort
	}
	return binary.BigEndian.Uint64(response[8:]), response[16] == 1, nil
}

// Sequence returns the sequence number of the last commit that the server's state includes.
func (connection *Connection) Sequence() (uint64, error) {
	_, response, err := connection.Call(connection.begin(11))
	if err != nil {
		return 0, err
	}
	if len(response) < 8 {
		return 0, errShort
	}
	return binary.BigEndian.Uint64(response), nil
}

// Previous is the value that a key held just before a write.
type Previous struct {
	Held    bool
	Version uint64
	Value   []byte
}

// PutReturningPrevious puts the value, and returns the new version and what the key held before.
func (connection *Connection) PutReturningPrevious(key, value []byte) (version uint64, previous Previous, err error) {
	return connection.returningPrevious(appendBytes(appendBytes(connection.begin(12), key), value))
}

// DeleteReturningPrevious deletes the key, and returns the write's sequence number and what the key held before.
func (connection *Connection) DeleteReturningPrevious(key []byte) (sequence uint64, previous Previous, err error) {
	return connection.returningPrevious(appendBytes(connection.begin(13), key))
}

// returningPrevious sends a write of operation 12 or 13 and returns the number that its reply starts with and the previous value.
func (connection *Connection) returningPrevious(frame []byte) (number uint64, previous Previous, err error) {
	_, response, err := connection.Call(frame)
	if err != nil {
		return 0, Previous{}, err
	}
	if len(response) < 8 {
		return 0, Previous{}, errShort
	}
	number = binary.BigEndian.Uint64(response)
	response = response[8:]
	if len(response) < 1 {
		return 0, Previous{}, errShort
	}
	if response[0] == 0 {
		return number, Previous{}, nil
	}
	if len(response) < 9 {
		return 0, Previous{}, errShort
	}
	value, _, err := takeBytes(response[9:])
	return number, Previous{Held: true, Version: binary.BigEndian.Uint64(response[1:]), Value: value}, err
}
