package main

import (
	"iter"
	"testing"

	"GoLogDB/client"
)

// The tests of the clients run each scenario against the Go client in GoLogDB/client through clientUnderTest.

// A scanCall is one call of Scan, whose prefix is from, or of ScanRange, whose start is from.
type scanCall struct {
	ranged  bool
	from    []byte
	end     *[]byte
	options client.ScanOptions
}

// A scanner returns the next entries of one scan, at most limit of them, or all that remain for a limit of 0.
type scanner func(limit int) ([]client.Entry, error)

type clientUnderTest interface {
	Get(key []byte) (client.Entry, bool, error)
	Version(key []byte) (uint64, bool, error)
	MultiGet(keys [][]byte) ([]*client.Entry, error)
	Count(prefix []byte) (uint64, error)
	CountByDelimiter(prefix []byte, delimiter byte) ([]client.Group, error)
	CountByLength(prefix []byte, length uint32) ([]client.Group, error)
	open(t *testing.T, call scanCall) scanner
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
}

// A dialer connects one client, over TLS when certificateAuthorityFile is set.
type dialer func(t *testing.T, address, certificateAuthorityFile, name, password string) (clientUnderTest, error)

func forEachClient(t *testing.T, scenario func(t *testing.T, dial dialer)) {
	t.Run("go", func(t *testing.T) { scenario(t, dialGoClient) })
}

func mustDial(t *testing.T, dial dialer, address, certificateAuthorityFile, name, password string) clientUnderTest {
	t.Helper()
	connected, err := dial(t, address, certificateAuthorityFile, name, password)
	if err != nil {
		t.Fatal(err)
	}
	return connected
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

func (c goClient) open(t *testing.T, call scanCall) scanner {
	entries := c.Scan(call.from, call.options)
	if call.ranged {
		entries = c.ScanRange(call.from, call.end, call.options)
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
