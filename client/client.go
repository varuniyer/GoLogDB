// Package client is a client of a gologdb server by docs/protocol.md, on Go's standard library.
package client

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net"
	"os"
	"time"
)

// These numbers are the ones of docs/protocol.md. The tests run the client against the server.
const (
	protocolVersion = 1

	operationGet                      = 1
	operationMultiGet                 = 2
	operationScan                     = 3
	operationCount                    = 4
	operationPut                      = 5
	operationDelete                   = 6
	operationTransaction              = 7
	operationLease                    = 8
	operationRangeScan                = 9
	operationRangeDelete              = 10
	operationSequence                 = 11
	operationPutReturningPrevious     = 12
	operationDeleteReturningPrevious  = 13
	operationSetCredential            = 16
	operationDeleteCredential         = 17
	operationListCredentials          = 18
	operationDeleteProjectKeys        = 19
	operationSetCompressionDictionary = 22

	statusOK             = 0
	statusRefused        = 1
	statusTooFewReplicas = 10
	statusUnconfirmed    = 11

	flagKeysOnly = 1
	flagReverse  = 2
	flagResume   = 4

	groupingNone        = 0
	groupingByDelimiter = 1
	groupingByLength    = 2

	conditionVersion = 0
	conditionAbsent  = 1
	conditionRange   = 2
	conditionValue   = 3

	effectPut    = 0
	effectDelete = 1
	effectAdd    = 2
)

// defaultTimeout is the Timeout of a new Client.
const defaultTimeout = time.Minute

// A ServerError is a reply whose status is another one than OK or Refused, such as 9 from a replica.
type ServerError struct {
	Status byte
	Text   string
}

func (e *ServerError) Error() string {
	return fmt.Sprintf("The server answered the status %d. %s", e.Status, e.Text)
}

// A TooFewReplicas is a write that the primary refused before it committed it, because fewer replicas are up
// to date than its -synchronous-replicas flag requires.
type TooFewReplicas struct{ ServerError }

// Unwrap lets errors.As find the ServerError.
func (e *TooFewReplicas) Unwrap() error { return &e.ServerError }

// An UnconfirmedWrite is a write that the primary committed and that the required replicas had yet to confirm
// at -synchronous-timeout. The write stays committed at Sequence, and a failover may lose it.
type UnconfirmedWrite struct {
	ServerError
	Sequence uint64
}

// Unwrap lets errors.As find the ServerError.
func (e *UnconfirmedWrite) Unwrap() error { return &e.ServerError }

var errShortReply = errors.New("The reply ends inside a field.")

// An Entry is a key with its version. HasValue says that the reply held the value.
type Entry struct {
	Key, Value []byte
	Version    uint64
	HasValue   bool
}

// A Pair is a key and a value to put.
type Pair struct{ Key, Value []byte }

// A Group is a group's key and the number of keys in it.
type Group struct {
	Key   []byte
	Count uint64
}

// Previous is the reply of a write that returns the previous value: the write's version, or sequence number for a
// delete, and the entry that the write replaced, which is nil when the key was absent before the write.
type Previous struct {
	Version uint64
	Entry   *Entry
}

// A Lease says whether the owner holds the lease, and holds the holder's expiry on the server's clock, in
// nanoseconds since the Unix epoch.
type Lease struct {
	Taken  bool
	Expiry uint64
}

// A Result is an applied transaction's sequence number and the sum of each Add.
type Result struct {
	Sequence uint64
	Sums     []int64
}

// A Condition is an AtVersion, Absent, AtValue, or RangeCondition.
type Condition interface{ appendCondition(body []byte) []byte }

// AtVersion holds when the key is present at the version.
type AtVersion struct {
	Key     []byte
	Version uint64
}

// Absent holds when the project lacks the key.
type Absent struct{ Key []byte }

// AtValue holds when the key is present with exactly this value.
type AtValue struct{ Key, Value []byte }

// RangeCondition holds when every key from Start up to End, which the range leaves out, keeps its state at Sequence.
// A nil End leaves the range open above.
type RangeCondition struct {
	Start    []byte
	End      *[]byte
	Sequence uint64
}

func conditionHead(body, key []byte, kind byte, number uint64) []byte {
	return binary.BigEndian.AppendUint64(append(appendBytes(body, key), kind), number)
}

func (c AtVersion) appendCondition(body []byte) []byte {
	return conditionHead(body, c.Key, conditionVersion, c.Version)
}

func (c Absent) appendCondition(body []byte) []byte {
	return conditionHead(body, c.Key, conditionAbsent, 0)
}

func (c RangeCondition) appendCondition(body []byte) []byte {
	return appendBytes(conditionHead(body, c.Start, conditionRange, c.Sequence), endKey(c.End))
}

func (c AtValue) appendCondition(body []byte) []byte {
	return appendBytes(conditionHead(body, c.Key, conditionValue, 0), c.Value)
}

// An Effect is a Put, Delete, or Add.
type Effect interface {
	appendEffect(body []byte) []byte
	key() []byte
}

type Put struct{ Key, Value []byte }

type Delete struct{ Key []byte }

// Add adds Amount to the decimal counter under the key, where a missing key counts as 0.
type Add struct {
	Key    []byte
	Amount int64
}

func (e Put) appendEffect(body []byte) []byte {
	return appendBytes(appendBytes(append(body, effectPut), e.Key), e.Value)
}

func (e Delete) appendEffect(body []byte) []byte {
	return appendBytes(append(body, effectDelete), e.Key)
}

func (e Add) appendEffect(body []byte) []byte {
	return binary.BigEndian.AppendUint64(appendBytes(append(body, effectAdd), e.Key), uint64(e.Amount))
}

func (e Put) key() []byte { return e.Key }

func (e Delete) key() []byte { return e.Key }

func (e Add) key() []byte { return e.Key }

// endKey returns a range's end as the protocol writes it, where an empty key states a range that is open above.
func endKey(end *[]byte) []byte {
	if end == nil {
		return nil
	}
	return *end
}

// PrefixEnd returns the end key of the range of the keys that start with prefix, or nil for the range of an empty
// prefix or of a prefix of 0xff bytes alone, which is open above.
func PrefixEnd(prefix []byte) *[]byte {
	bound := prefix
	for len(bound) > 0 && bound[len(bound)-1] == 0xff {
		bound = bound[:len(bound)-1]
	}
	if len(bound) == 0 {
		return nil
	}
	end := bytes.Clone(bound)
	end[len(end)-1]++
	return &end
}

func appendBytes(body, content []byte) []byte {
	return append(binary.BigEndian.AppendUint32(body, uint32(len(content))), content...)
}

func request(operation byte, leading ...[]byte) []byte {
	body := []byte{operation}
	for _, content := range leading {
		body = appendBytes(body, content)
	}
	return body
}

// fields reads the fields of one reply in order. The first read past the reply's end sets err, and every read
// from then on returns zero values.
type fields struct {
	status byte
	rest   []byte
	err    error
}

func (f *fields) take(length int) []byte {
	if f.err != nil || length < 0 || length > len(f.rest) {
		f.err = errShortReply
		return nil
	}
	taken := f.rest[:length:length]
	f.rest = f.rest[length:]
	return taken
}

func (f *fields) flag() bool {
	taken := f.take(1)
	return len(taken) == 1 && taken[0] == 1
}

func (f *fields) uint32() uint32 {
	if taken := f.take(4); taken != nil {
		return binary.BigEndian.Uint32(taken)
	}
	return 0
}

func (f *fields) uint64() uint64 {
	if taken := f.take(8); taken != nil {
		return binary.BigEndian.Uint64(taken)
	}
	return 0
}

func (f *fields) bytes() []byte { return f.take(int(f.uint32())) }

// count reads a number of items, each of which the reply holds in at least one byte.
func (f *fields) count() int {
	number := int(f.uint32())
	if number > len(f.rest) {
		f.err = errShortReply
		return 0
	}
	return number
}

func (f *fields) groups() ([]Group, error) {
	var found []Group
	for range f.count() {
		found = append(found, Group{f.bytes(), f.uint64()})
	}
	return found, f.err
}

// A Client is one connection that logs in with one credential. One goroutine uses it at a time. Timeout bounds
// each write of requests and each read of a reply, and starts at one minute.
type Client struct {
	Timeout    time.Duration
	connection net.Conn
	reader     *bufio.Reader
}

// TLSConfiguration trusts the certificates of one PEM file alone.
func TLSConfiguration(certificateAuthorityFile string) (*tls.Config, error) {
	content, err := os.ReadFile(certificateAuthorityFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(content) {
		return nil, errors.New("The file " + certificateAuthorityFile + " holds no certificate in PEM.")
	}
	return &tls.Config{RootCAs: roots}, nil
}

// A Dialer states how to reach a server. The zero Dialer connects over plain TCP. A TLS configuration makes the
// connection TLS, whose certificate must name the configuration's ServerName or else the address's host. Wrap
// wraps the TCP connection below TLS.
type Dialer struct {
	TLS  *tls.Config
	Wrap func(net.Conn) net.Conn
}

// Dial connects to the server at host:port and logs in.
func (d Dialer) Dial(address, name, password string) (*Client, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	connection, err := net.DialTimeout("tcp", address, defaultTimeout)
	if err != nil {
		return nil, err
	}
	if d.Wrap != nil {
		connection = d.Wrap(connection)
	}
	if d.TLS != nil {
		configuration := d.TLS.Clone()
		if configuration.ServerName == "" {
			configuration.ServerName = host
		}
		connection = tls.Client(connection, configuration)
	}
	c := &Client{Timeout: defaultTimeout, connection: connection, reader: bufio.NewReaderSize(connection, 64<<10)}
	if _, err := c.call(appendBytes(appendBytes([]byte{protocolVersion}, []byte(name)), []byte(password))); err != nil {
		connection.Close()
		return nil, err
	}
	return c, nil
}

func (c *Client) Close() error { return c.connection.Close() }

func (c *Client) setDeadline() error { return c.connection.SetDeadline(time.Now().Add(c.Timeout)) }

func (c *Client) send(bodies ...[]byte) error {
	var frames []byte
	for _, body := range bodies {
		frames = appendBytes(frames, body)
	}
	if err := c.setDeadline(); err != nil {
		return err
	}
	_, err := c.connection.Write(frames)
	return err
}

// receive reads one reply into a buffer of its own, so the slices of its fields stay valid.
func (c *Client) receive() (fields, error) {
	if err := c.setDeadline(); err != nil {
		return fields{}, err
	}
	var length [4]byte
	if _, err := io.ReadFull(c.reader, length[:]); err != nil {
		return fields{}, fmt.Errorf("The server ended the connection: %w", err)
	}
	reply := make([]byte, binary.BigEndian.Uint32(length[:]))
	if _, err := io.ReadFull(c.reader, reply); err != nil {
		return fields{}, fmt.Errorf("The server ended the connection inside a reply: %w", err)
	}
	if len(reply) == 0 {
		return fields{}, errShortReply
	}
	switch status, text := reply[0], reply[1:]; {
	case status == statusTooFewReplicas:
		return fields{}, &TooFewReplicas{ServerError{status, string(text)}}
	case status == statusUnconfirmed:
		rest := fields{rest: text}
		sequence := rest.uint64()
		return fields{}, errors.Join(rest.err, &UnconfirmedWrite{
			ServerError{status, fmt.Sprintf("The write is committed through sequence number %d.", sequence)}, sequence})
	case status > statusRefused:
		return fields{}, &ServerError{status, string(text)}
	default:
		return fields{status: status, rest: text}, nil
	}
}

func (c *Client) call(body []byte) (fields, error) {
	if err := c.send(body); err != nil {
		return fields{}, err
	}
	return c.receive()
}

// number sends a request whose reply is one number of 8 bytes.
func (c *Client) number(body []byte) (uint64, error) {
	reply, err := c.call(body)
	if err != nil {
		return 0, err
	}
	number := reply.uint64()
	return number, reply.err
}

func (c *Client) get(key []byte, flags byte, version uint64) (Entry, bool, error) {
	reply, err := c.call(binary.BigEndian.AppendUint64(append(request(operationGet, key), flags), version))
	if err != nil || !reply.flag() {
		return Entry{}, false, errors.Join(err, reply.err)
	}
	entry := Entry{Key: key, Version: reply.uint64()}
	if flags&flagKeysOnly == 0 && reply.flag() {
		entry.Value, entry.HasValue = reply.bytes(), true
	}
	return entry, reply.err == nil, reply.err
}

// Get returns the key's Entry, and false for a key that the project lacks.
func (c *Client) Get(key []byte) (Entry, bool, error) { return c.get(key, 0, 0) }

// Version returns the key's version alone, and false for a key that the project lacks.
func (c *Client) Version(key []byte) (uint64, bool, error) {
	entry, found, err := c.get(key, flagKeysOnly, 0)
	return entry.Version, found, err
}

// GetIfVersionDiffers is Get, with a nil Value while the key is at the caller's version.
func (c *Client) GetIfVersionDiffers(key []byte, version uint64) (Entry, bool, error) {
	return c.get(key, 0, version)
}

// MultiGet returns one Entry for each key, in the keys' order, with nil for a key that the project lacks.
func (c *Client) MultiGet(keys [][]byte) ([]*Entry, error) {
	var entries []*Entry
	for len(entries) < len(keys) {
		remaining := keys[len(entries):]
		body := binary.BigEndian.AppendUint32([]byte{operationMultiGet}, uint32(len(remaining)))
		for _, key := range remaining {
			body = appendBytes(body, key)
		}
		reply, err := c.call(body)
		if err != nil {
			return nil, err
		}
		reply.flag()
		answered := reply.count()
		if answered < 1 || answered > len(remaining) {
			return nil, errors.Join(reply.err, errShortReply)
		}
		for _, key := range remaining[:answered] {
			var entry *Entry
			if reply.flag() {
				version := reply.uint64()
				entry = &Entry{key, reply.bytes(), version, true}
			}
			entries = append(entries, entry)
		}
		if reply.err != nil {
			return nil, reply.err
		}
	}
	return entries, nil
}

// ScanOptions change which entries a scan yields. Reverse yields them from the last key to the first, and KeysOnly
// leaves each Value nil. A Limit is the most entries that the scan yields. A scan with a Cursor starts past
// that key in the scan's order, and an empty key is a key like any other.
type ScanOptions struct {
	Reverse, KeysOnly bool
	Limit             *uint32
	Cursor            *[]byte
}

// scanRecord is what one range scan of a read set has read: the sequence number of its first reply, the key it
// read last, and whether it read to the end of its range.
type scanRecord struct {
	start                        []byte
	last, end                    *[]byte
	reverse, sequenced, finished bool
	sequence                     uint64
}

// entries yields a scan's entries a page at a time. The opening holds the operation and its range, and a range
// scan's reply starts with a sequence number, which record takes with the last key that the caller takes.
func (c *Client) entries(opening []byte, options ScanOptions, record *scanRecord) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		var flags byte
		if options.KeysOnly {
			flags |= flagKeysOnly
		}
		if options.Reverse {
			flags |= flagReverse
		}
		var after []byte
		if options.Cursor != nil {
			flags, after = flags|flagResume, *options.Cursor
		}
		for more, yielded := true, uint32(0); more && (options.Limit == nil || yielded < *options.Limit); {
			limit := uint32(math.MaxUint32)
			if options.Limit != nil {
				limit = *options.Limit - yielded
			}
			body := appendBytes(append(bytes.Clone(opening), flags), after)
			reply, err := c.call(binary.BigEndian.AppendUint32(body, limit))
			if err != nil {
				yield(Entry{}, err)
				return
			}
			if opening[0] == operationRangeScan {
				sequence := reply.uint64()
				if record != nil && !record.sequenced && reply.err == nil {
					record.sequence, record.sequenced = sequence, true
				}
			}
			more = reply.flag()
			for range reply.count() {
				entry := Entry{Key: reply.bytes(), Version: reply.uint64()}
				if !options.KeysOnly {
					entry.Value, entry.HasValue = reply.bytes(), true
				}
				if reply.err != nil {
					break
				}
				after, yielded = bytes.Clone(entry.Key), yielded+1
				if record != nil {
					record.last = new(after)
				}
				if !yield(entry, nil) {
					return
				}
			}
			if reply.err != nil {
				yield(Entry{}, reply.err)
				return
			}
			if record != nil && !more {
				record.finished = true
			}
			flags |= flagResume
		}
	}
}

// Scan yields the entries whose keys start with prefix, in key order. Each page reads the store at its own request.
func (c *Client) Scan(prefix []byte, options ScanOptions) iter.Seq2[Entry, error] {
	return c.entries(request(operationScan, prefix), options, nil)
}

// ScanRange yields the entries whose keys lie from start up to end, which the range leaves out, and otherwise it
// scans as Scan does. A nil end leaves the range open above.
func (c *Client) ScanRange(start []byte, end *[]byte, options ScanOptions) iter.Seq2[Entry, error] {
	return c.entries(request(operationRangeScan, start, endKey(end)), options, nil)
}

func countBody(prefix []byte, grouping byte, parameter uint32) []byte {
	return binary.BigEndian.AppendUint32(append(request(operationCount, prefix), grouping), parameter)
}

// Count returns the number of keys that start with prefix.
func (c *Client) Count(prefix []byte) (uint64, error) {
	return c.number(countBody(prefix, groupingNone, 0))
}

func (c *Client) grouped(prefix []byte, grouping byte, parameter uint32) ([]Group, error) {
	reply, err := c.call(countBody(prefix, grouping, parameter))
	if err != nil {
		return nil, err
	}
	return reply.groups()
}

// CountByDelimiter counts the keys under prefix in groups. A key's group is the key through the first delimiter
// byte after prefix.
func (c *Client) CountByDelimiter(prefix []byte, delimiter byte) ([]Group, error) {
	return c.grouped(prefix, groupingByDelimiter, uint32(delimiter))
}

// CountByLength counts the keys under prefix in groups. A key's group is its first length bytes.
func (c *Client) CountByLength(prefix []byte, length uint32) ([]Group, error) {
	return c.grouped(prefix, groupingByLength, length)
}

// Sequence returns the sequence number of the state that the server holds now. A replica returns its own.
func (c *Client) Sequence() (uint64, error) { return c.number([]byte{operationSequence}) }

// Put sets the key's value and returns the key's new version.
func (c *Client) Put(key, value []byte) (uint64, error) {
	return c.number(request(operationPut, key, value))
}

// PutMany sends every put before it reads a reply, and returns the versions in the pairs' order, or the first
// failure after it has read every reply.
func (c *Client) PutMany(pairs []Pair) ([]uint64, error) {
	bodies := make([][]byte, len(pairs))
	for i, pair := range pairs {
		bodies[i] = request(operationPut, pair.Key, pair.Value)
	}
	if err := c.send(bodies...); err != nil {
		return nil, err
	}
	var versions []uint64
	var failure error
	for range pairs {
		reply, err := c.receive()
		version := reply.uint64()
		if err == nil {
			err = reply.err
		}
		if failure == nil {
			failure = err
		}
		versions = append(versions, version)
	}
	if failure != nil {
		return nil, failure
	}
	return versions, nil
}

func (c *Client) previous(key, body []byte) (Previous, error) {
	reply, err := c.call(body)
	if err != nil {
		return Previous{}, err
	}
	previous := Previous{Version: reply.uint64()}
	if reply.flag() {
		version := reply.uint64()
		previous.Entry = &Entry{key, reply.bytes(), version, true}
	}
	return previous, reply.err
}

// PutReturningPrevious sets the key's value and returns the new version with the entry that the put replaced.
func (c *Client) PutReturningPrevious(key, value []byte) (Previous, error) {
	return c.previous(key, request(operationPutReturningPrevious, key, value))
}

// DeleteReturningPrevious removes the key and returns the sequence number of the removal with the entry that the
// delete removed.
func (c *Client) DeleteReturningPrevious(key []byte) (Previous, error) {
	return c.previous(key, request(operationDeleteReturningPrevious, key))
}

// Delete removes the key and returns the sequence number of the removal.
func (c *Client) Delete(key []byte) (uint64, error) {
	return c.number(request(operationDelete, key))
}

// DeleteRange removes the keys from start up to end, which the range leaves out, and returns their number. It sends
// requests that each delete at most limit keys, which is at least 1, or the server's cap for a nil limit.
func (c *Client) DeleteRange(start []byte, end *[]byte, limit *uint32) (uint64, error) {
	chunk := uint32(math.MaxUint32)
	if limit != nil {
		if *limit < 1 {
			return 0, errors.New("A range delete's limit is at least 1.")
		}
		chunk = *limit
	}
	var deleted uint64
	for more := true; more; {
		reply, err := c.call(binary.BigEndian.AppendUint32(request(operationRangeDelete, start, endKey(end)), chunk))
		if err != nil {
			return deleted, err
		}
		reply.uint64()
		deleted += reply.uint64()
		more = reply.flag()
		// The next request starts just past the last deleted key.
		start = append(bytes.Clone(reply.bytes()), 0)
		if reply.err != nil {
			return deleted, reply.err
		}
	}
	return deleted, nil
}

// Transaction applies the effects when every condition holds, and returns false when a condition fails.
func (c *Client) Transaction(conditions []Condition, effects []Effect) (Result, bool, error) {
	body := binary.BigEndian.AppendUint32([]byte{operationTransaction}, uint32(len(conditions)))
	for _, condition := range conditions {
		body = condition.appendCondition(body)
	}
	body = binary.BigEndian.AppendUint32(body, uint32(len(effects)))
	for _, effect := range effects {
		body = effect.appendEffect(body)
	}
	reply, err := c.call(body)
	if err != nil || reply.status == statusRefused {
		return Result{}, false, err
	}
	result := Result{Sequence: reply.uint64()}
	for range reply.count() {
		result.Sums = append(result.Sums, int64(reply.uint64()))
	}
	return result, reply.err == nil, reply.err
}

// Lease asks for the key's lease for the owner, which the server grants unless another owner's lease is running.
func (c *Client) Lease(key, owner []byte, milliseconds uint64) (Lease, error) {
	reply, err := c.call(binary.BigEndian.AppendUint64(request(operationLease, key, owner), milliseconds))
	if err != nil {
		return Lease{}, err
	}
	lease := Lease{reply.status == statusOK, reply.uint64()}
	return lease, reply.err
}

// SetCredential creates or replaces a project's credential. The administrative credential alone may call this.
func (c *Client) SetCredential(name, password string) error {
	_, err := c.call(request(operationSetCredential, []byte(name), []byte(password)))
	return err
}

// DeleteCredential deletes a project's credential and returns whether it existed. The project's keys stay.
func (c *Client) DeleteCredential(name string) (bool, error) {
	reply, err := c.call(request(operationDeleteCredential, []byte(name)))
	if err != nil {
		return false, err
	}
	existed := reply.flag()
	return existed, reply.err
}

// ListCredentials returns the names of the projects that have a credential, in order.
func (c *Client) ListCredentials() ([]string, error) {
	reply, err := c.call([]byte{operationListCredentials})
	if err != nil {
		return nil, err
	}
	var names []string
	for range reply.count() {
		names = append(names, string(reply.bytes()))
	}
	return names, reply.err
}

// SetCompressionDictionary stores a compression dictionary that the server's later commits use (see
// docs/format.md). The administrative credential alone may call this.
func (c *Client) SetCompressionDictionary(number uint32, dictionary []byte) error {
	_, err := c.call(appendBytes(binary.BigEndian.AppendUint32([]byte{operationSetCompressionDictionary}, number), dictionary))
	return err
}

// DeleteProjectKeys deletes every key of a project whose credential is deleted, and returns their number.
func (c *Client) DeleteProjectKeys(name string) (uint64, error) {
	return c.number(request(operationDeleteProjectKeys, []byte(name)))
}
