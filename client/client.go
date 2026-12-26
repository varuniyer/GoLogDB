// Package client is a client of a gologdb server by docs/protocol.md, on Go's standard library.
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
	"time"
)

// These numbers are the ones of docs/protocol.md. The tests run the client against the server.
const (
	protocolVersion = 1

	operationGet                      = 1
	operationPut                      = 5
	operationDelete                   = 6
	operationLease                    = 8
	operationSequence                 = 11
	operationPutReturningPrevious     = 12
	operationDeleteReturningPrevious  = 13
	operationSetCredential            = 16
	operationSetCompressionDictionary = 22

	statusOK             = 0
	statusRefused        = 1
	statusTooFewReplicas = 10
	statusUnconfirmed    = 11

	flagKeysOnly = 1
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
// connection TLS, whose certificate must name the configuration's ServerName or else the address's host.
type Dialer struct {
	TLS *tls.Config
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

// SetCompressionDictionary stores a compression dictionary that the server's later commits use (see
// docs/format.md). The administrative credential alone may call this.
func (c *Client) SetCompressionDictionary(number uint32, dictionary []byte) error {
	_, err := c.call(appendBytes(binary.BigEndian.AppendUint32([]byte{operationSetCompressionDictionary}, number), dictionary))
	return err
}
