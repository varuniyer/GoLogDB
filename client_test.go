package main

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gologdb/store"
)

const adminPassword = "the administrative password"

// startServer serves a new store on a loopback port, over TLS when encryption is set, under the
// limits that adjust leaves.
func startServer(t *testing.T, encryption *tls.Config, adjust func(*limits)) (runningServer *server, address string) {
	t.Helper()
	opened, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { opened.Close() })
	return serveStore(t, opened, encryption, adjust)
}

func serveStore(t *testing.T, opened *store.Store, encryption *tls.Config, adjust func(*limits)) (runningServer *server, address string) {
	t.Helper()
	hash, err := hashPassword(adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	check, err := readPasswordHash(hash)
	if err != nil {
		t.Fatal(err)
	}
	if runningServer, err = newServer(opened, check, []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if encryption != nil {
		listener = tls.NewListener(listener, encryption)
	}
	t.Cleanup(func() { listener.Close() })
	adjust(&runningServer.limits)
	go runningServer.serve(listener)
	return runningServer, listener.Addr().String()
}

// newCertificate writes a self-signed certificate for 127.0.0.1 and its key into a directory, and
// returns the server's configuration and the client's, which trusts that certificate alone.
func newCertificate(t *testing.T, directory string) (serverConfiguration, client *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "gologdb test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true}
	certificateEncoding, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	privateKeyEncoding, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certificateFileContent := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateEncoding})
	privateKeyFileContent := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateKeyEncoding})
	for name, content := range map[string][]byte{"certificate.pem": certificateFileContent, "key.pem": privateKeyFileContent} {
		if err := os.WriteFile(filepath.Join(directory, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pair, err := tls.X509KeyPair(certificateFileContent, privateKeyFileContent)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certificateFileContent)
	return &tls.Config{Certificates: []tls.Certificate{pair}}, &tls.Config{RootCAs: roots}
}

// A testClient is one connection that sends frames and reads replies.
type testClient struct {
	socket net.Conn
	reader *bufio.Reader
}

// connect opens a connection without a first frame.
func connect(t testing.TB, address string, encryption *tls.Config) *testClient {
	t.Helper()
	var socket net.Conn
	var err error
	network := "tcp"
	// An absolute path names a Unix socket, whose server holds the certificate for 127.0.0.1.
	if filepath.IsAbs(address) {
		network = "unix"
		if encryption != nil {
			encryption = encryption.Clone()
			encryption.ServerName = "127.0.0.1"
		}
	}
	if encryption != nil {
		socket, err = tls.Dial(network, address, encryption)
	} else {
		socket, err = net.Dial(network, address)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { socket.Close() })
	return &testClient{socket: socket, reader: bufio.NewReader(socket)}
}

// login opens a connection and requires that the server accepts the name and password.
func login(t testing.TB, address string, encryption *tls.Config, name, password string) *testClient {
	t.Helper()
	client := connect(t, address, encryption)
	if reply, err := client.call(helloFrame(name, password)); err != nil || len(reply) != 1 || reply[0] != statusOK {
		t.Fatalf("the login of %s answered %v, %v", name, reply, err)
	}
	return client
}

func (client *testClient) send(body []byte) error {
	_, err := client.socket.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...))
	return err
}

func (client *testClient) receive() ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(client.reader, header[:]); err != nil {
		return nil, err
	}
	reply := make([]byte, binary.BigEndian.Uint32(header[:]))
	_, err := io.ReadFull(client.reader, reply)
	return reply, err
}

func (client *testClient) call(body []byte) ([]byte, error) {
	if err := client.send(body); err != nil {
		return nil, err
	}
	return client.receive()
}

// must sends a request and returns the fields of its reply after the status, which it requires.
func (client *testClient) must(t testing.TB, status byte, body []byte) *fields {
	t.Helper()
	reply, err := client.call(body)
	if err != nil || len(reply) == 0 || reply[0] != status {
		t.Fatalf("the request %q answered %q, %v, and the test expects the status %d", body, reply, err, status)
	}
	return &fields{rest: reply[1:], whole: true}
}

// get returns a key's value and version.
func (client *testClient) get(t testing.TB, key string) (value string, version uint64, found bool) {
	t.Helper()
	frameFields := client.must(t, statusOK, getRequest(key))
	if frameFields.byte() == 0 {
		return "", 0, false
	}
	version = frameFields.uint64()
	frameFields.byte()
	return string(frameFields.bytes()), version, true
}

// A listing is a scan's reply.
type listing struct {
	keys, values []string
	more         bool
}

func (client *testClient) scan(t testing.TB, prefix string, flags byte, after string, limit uint32) (listed listing) {
	t.Helper()
	return readListing(t, client.must(t, statusOK, scanRequest(prefix, flags, after, limit)), flags)
}

// rangeScan returns a range scan's listing and the sequence number that its reply carries.
func (client *testClient) rangeScan(t testing.TB, start, end string, flags byte, after string, limit uint32) (listed listing, sequence uint64) {
	t.Helper()
	frameFields := client.must(t, statusOK, rangeScanRequest(start, end, flags, after, limit))
	sequence = frameFields.uint64()
	return readListing(t, frameFields, flags), sequence
}

// readListing reads the more byte and the entries of a scan reply's fields.
func readListing(t testing.TB, frameFields *fields, flags byte) (listed listing) {
	t.Helper()
	listed.more = frameFields.byte() == 1
	for count := frameFields.uint32(); count > 0; count-- {
		listed.keys = append(listed.keys, string(frameFields.bytes()))
		frameFields.uint64()
		if flags&flagKeysOnly == 0 {
			listed.values = append(listed.values, string(frameFields.bytes()))
		}
	}
	if !frameFields.whole || len(frameFields.rest) != 0 {
		t.Fatalf("the scan's reply ends at another place than its last entry")
	}
	return listed
}

// A deletion is a range delete's reply.
type deletion struct {
	sequence, deleted uint64
	more              bool
	last              string
}

// deleteRange sends a range delete and returns its reply.
func (client *testClient) deleteRange(t testing.TB, start, end string, limit uint32) (done deletion) {
	t.Helper()
	frameFields := client.must(t, statusOK, rangeDeleteRequest(start, end, limit))
	done.sequence, done.deleted, done.more, done.last = frameFields.uint64(), frameFields.uint64(), frameFields.byte() == 1, string(frameFields.bytes())
	if !frameFields.whole || len(frameFields.rest) != 0 {
		t.Fatal("the range delete's reply ends at another place than its last key")
	}
	return done
}
