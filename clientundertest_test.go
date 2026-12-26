package main

import (
	"testing"

	"GoLogDB/client"
)

// The tests of the clients run each scenario against the Go client in GoLogDB/client through clientUnderTest.

type clientUnderTest interface {
	Get(key []byte) (client.Entry, bool, error)
	Version(key []byte) (uint64, bool, error)
	GetIfVersionDiffers(key []byte, version uint64) (client.Entry, bool, error)
	Sequence() (uint64, error)
	Put(key, value []byte) (uint64, error)
	PutMany(pairs []client.Pair) ([]uint64, error)
	PutReturningPrevious(key, value []byte) (client.Previous, error)
	Delete(key []byte) (uint64, error)
	DeleteReturningPrevious(key []byte) (client.Previous, error)
	Lease(key, owner []byte, milliseconds uint64) (client.Lease, error)
	SetCredential(name, password string) error
	SetCompressionDictionary(number uint32, dictionary []byte) error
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
