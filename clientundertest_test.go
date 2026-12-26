package main

import (
	"iter"
	"os"
	"testing"

	"GoLogDB/client"
)

// The tests of the clients run each scenario against the Go client in GoLogDB/client and against the Python client,
// which clients/python/runner.py runs under the interpreter that GOLOGDB_PYTHON names.

// A scanCall is one call of Scan, whose prefix is from, or of ScanRange, whose start is from.
type scanCall struct {
	ranged  bool
	from    []byte
	end     *[]byte
	options client.ScanOptions
}

// A scanner returns the next entries of one scan, at most limit of them, or all that remain for a limit of 0.
type scanner func(limit int) ([]client.Entry, error)

// readingClient holds the reads that a connection and a read set share.
type readingClient interface {
	Get(key []byte) (client.Entry, bool, error)
	Version(key []byte) (uint64, bool, error)
	MultiGet(keys [][]byte) ([]*client.Entry, error)
	Count(prefix []byte) (uint64, error)
	CountByDelimiter(prefix []byte, delimiter byte) ([]client.Group, error)
	CountByLength(prefix []byte, length uint32) ([]client.Group, error)
	open(t *testing.T, call scanCall) scanner
}

type readSetUnderTest interface {
	readingClient
	Put(key, value []byte)
	Delete(key []byte)
	Add(key []byte, amount int64)
	Commit(checkReads bool) error
	Result() (client.Result, bool)
	ReadSequence() (uint64, bool)
}

type clientUnderTest interface {
	readingClient
	GetIfVersionDiffers(key []byte, version uint64) (client.Entry, bool, error)
	Sequence() (uint64, error)
	Put(key, value []byte) (uint64, error)
	PutMany(pairs []client.Pair) ([]uint64, error)
	PutReturningPrevious(key, value []byte) (client.Previous, error)
	Delete(key []byte) (uint64, error)
	DeleteReturningPrevious(key []byte) (client.Previous, error)
	DeleteRange(start []byte, end *[]byte, limit *uint32) (uint64, error)
	Transaction(conditions []client.Condition, effects []client.Effect) (client.Result, bool, error)
	Lease(key, owner []byte, milliseconds uint64) (client.Lease, error)
	SetCredential(name, password string) error
	DeleteCredential(name string) (bool, error)
	ListCredentials() ([]string, error)
	SetCompressionDictionary(number uint32, dictionary []byte) error
	DeleteProjectKeys(name string) (uint64, error)
	readSet(t *testing.T) readSetUnderTest
	run(t *testing.T, attempts int, function func(readSetUnderTest) error) error
}

// A dialer connects one client, over TLS when certificateAuthorityFile is set.
type dialer func(t *testing.T, address, certificateAuthorityFile, name, password string) (clientUnderTest, error)

func forEachClient(t *testing.T, scenario func(t *testing.T, dial dialer)) {
	t.Run("go", func(t *testing.T) { scenario(t, dialGoClient) })
	t.Run("python", func(t *testing.T) {
		if os.Getenv("GOLOGDB_PYTHON") == "" {
			t.Skip("set GOLOGDB_PYTHON to an interpreter with pydantic to run the Python client")
		}
		scenario(t, dialPythonClient)
	})
}

func mustDial(t *testing.T, dial dialer, address, certificateAuthorityFile, name, password string) clientUnderTest {
	t.Helper()
	connected, err := dial(t, address, certificateAuthorityFile, name, password)
	if err != nil {
		t.Fatal(err)
	}
	return connected
}

// openGoScan opens a scan of a connection or of a read set.
func openGoScan(t *testing.T, source interface {
	Scan(prefix []byte, options client.ScanOptions) iter.Seq2[client.Entry, error]
	ScanRange(start []byte, end *[]byte, options client.ScanOptions) iter.Seq2[client.Entry, error]
}, call scanCall) scanner {
	entries := source.Scan(call.from, call.options)
	if call.ranged {
		entries = source.ScanRange(call.from, call.end, call.options)
	}
	next, stop := iter.Pull2(entries)
	t.Cleanup(stop)
	return func(limit int) ([]client.Entry, error) {
		var taken []client.Entry
		for limit == 0 || len(taken) < limit {
			entry, err, more := next()
			if !more || err != nil {
				return taken, err
			}
			taken = append(taken, entry)
		}
		return taken, nil
	}
}

type goClient struct{ *client.Client }

func dialGoClient(t *testing.T, address, certificateAuthorityFile, name, password string) (clientUnderTest, error) {
	var dialing client.Dialer
	if certificateAuthorityFile != "" {
		configuration, err := client.TLSConfiguration(certificateAuthorityFile)
		if err != nil {
			return nil, err
		}
		dialing.TLS = configuration
	}
	connected, err := dialing.Dial(address, name, password)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { connected.Close() })
	return goClient{connected}, nil
}

func (c goClient) open(t *testing.T, call scanCall) scanner { return openGoScan(t, c.Client, call) }

func (c goClient) readSet(*testing.T) readSetUnderTest { return goReadSet{c.NewReadSetTransaction()} }

func (c goClient) run(_ *testing.T, attempts int, function func(readSetUnderTest) error) error {
	return c.RunReadSetTransaction(attempts, func(readSet *client.ReadSetTransaction) error { return function(goReadSet{readSet}) })
}

type goReadSet struct{ *client.ReadSetTransaction }

func (r goReadSet) open(t *testing.T, call scanCall) scanner {
	return openGoScan(t, r.ReadSetTransaction, call)
}
