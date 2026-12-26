package main

import (
	"bytes"
	"crypto/tls"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"GoLogDB/client"
)

// A clientFixture is a server with the projects one and two, and a connection that is logged in as one.
type clientFixture struct {
	t                    *testing.T
	dial                 dialer
	address, certificate string
	one                  clientUnderTest
}

func newClientFixture(t *testing.T, dial dialer) clientFixture {
	t.Helper()
	directory := t.TempDir()
	serverTLS, _ := newCertificate(t, directory)
	_, address := startServer(t, serverTLS, keepLimits)
	fixture := clientFixture{t: t, dial: dial, address: address, certificate: filepath.Join(directory, "certificate.pem")}
	admin := fixture.loginAs("admin", adminPassword)
	for _, name := range []string{"one", "two"} {
		if err := admin.SetCredential(name, "the password of "+name); err != nil {
			t.Fatal(err)
		}
	}
	fixture.one = fixture.loginAs("one", "the password of one")
	return fixture
}

func (fixture clientFixture) loginAs(name, password string) clientUnderTest {
	fixture.t.Helper()
	return mustDial(fixture.t, fixture.dial, fixture.address, fixture.certificate, name, password)
}

// forEachClientFixture runs the scenario once for each client, each with a server of its own.
func forEachClientFixture(t *testing.T, scenario func(t *testing.T, fixture clientFixture)) {
	forEachClient(t, func(t *testing.T, dial dialer) { scenario(t, newClientFixture(t, dial)) })
}

func must[Value any](value Value, err error) func(*testing.T) Value {
	return func(t *testing.T) Value {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
}

// expectEqual requires equal values, where an empty slice and a nil one in an Entry's Value differ.
func expectEqual(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %.300v, and want %.300v", got, want)
	}
}

func expectStatus(t *testing.T, err error, status byte) {
	t.Helper()
	var answered *client.ServerError
	if !errors.As(err, &answered) || answered.Status != status {
		t.Fatalf("got the error %v, and want the status %d", err, status)
	}
}

func TestClientsGetPutDelete(t *testing.T) {
	forEachClientFixture(t, func(t *testing.T, fixture clientFixture) {
		one, key := fixture.one, []byte("k")
		_, found, err := one.Get(key)
		expectEqual(t, []any{found, err}, []any{false, nil})
		_, found, err = one.Version(key)
		expectEqual(t, []any{found, err}, []any{false, nil})
		first := must(one.Put(key, []byte("v")))(t)
		entry, found, err := one.Get(key)
		expectEqual(t, []any{entry, found, err}, []any{client.Entry{Key: key, Value: []byte("v"), Version: first, HasValue: true}, true, nil})
		version, found, err := one.Version(key)
		expectEqual(t, []any{version, found, err}, []any{first, true, nil})
		entry, _, err = one.GetIfVersionDiffers(key, first)
		expectEqual(t, []any{entry, err}, []any{client.Entry{Key: key, Version: first}, nil})
		second := must(one.Put(key, []byte{}))(t)
		expectEqual(t, second, first+1)
		entry, _, err = one.GetIfVersionDiffers(key, first)
		expectEqual(t, []any{entry, err}, []any{client.Entry{Key: key, Value: []byte{}, Version: second, HasValue: true}, nil})
		_, found, err = one.GetIfVersionDiffers([]byte("absent"), first)
		expectEqual(t, []any{found, err}, []any{false, nil})
		expectEqual(t, must(one.Delete(key))(t), second+1)
		_, found, err = one.Get(key)
		expectEqual(t, []any{found, err}, []any{false, nil})
	})
}

func TestClientsPreviousValues(t *testing.T) {
	forEachClientFixture(t, func(t *testing.T, fixture clientFixture) {
		one, k := fixture.one, []byte("k")
		first := must(one.PutReturningPrevious(k, []byte("one")))(t)
		expectEqual(t, first.Entry, (*client.Entry)(nil))
		second := must(one.PutReturningPrevious(k, []byte("two")))(t)
		expectEqual(t, second, client.Previous{Version: first.Version + 1,
			Entry: &client.Entry{Key: k, Value: []byte("one"), Version: first.Version, HasValue: true}})
		removed := must(one.DeleteReturningPrevious(k))(t)
		expectEqual(t, removed, client.Previous{Version: second.Version + 1,
			Entry: &client.Entry{Key: k, Value: []byte("two"), Version: second.Version, HasValue: true}})
		_, found, err := one.Get(k)
		expectEqual(t, []any{found, err}, []any{false, nil})
		expectEqual(t, must(one.DeleteReturningPrevious(k))(t).Entry, (*client.Entry)(nil))
		must(one.Put([]byte("empty"), []byte{}))(t)
		expectEqual(t, must(one.DeleteReturningPrevious([]byte("empty")))(t).Entry,
			&client.Entry{Key: []byte("empty"), Value: []byte{}, Version: removed.Version + 2, HasValue: true})
	})
}

func TestClientsLease(t *testing.T) {
	forEachClientFixture(t, func(t *testing.T, fixture clientFixture) {
		one, key, me, you := fixture.one, []byte("lease"), []byte("me"), []byte("you")
		before := time.Now().UnixNano()
		taken := must(one.Lease(key, me, 60_000))(t)
		if !taken.Taken || taken.Expiry < uint64(before+int64(time.Minute)) || taken.Expiry > uint64(time.Now().Add(time.Minute).UnixNano()) {
			t.Fatalf("the lease is %v", taken)
		}
		expectEqual(t, must(one.Lease(key, you, 1))(t), client.Lease{Expiry: taken.Expiry})
		expectEqual(t, must(one.Lease(key, me, 1))(t).Taken, true)
		time.Sleep(10 * time.Millisecond)
		expectEqual(t, must(one.Lease(key, you, 1))(t).Taken, true)
	})
}

func TestClientsCompressionDictionary(t *testing.T) {
	forEachClientFixture(t, func(t *testing.T, fixture clientFixture) {
		sample := bytes.Repeat([]byte(`{"id":1,"status":"active","labels":["alpha","beta"]},`), 20)
		admin := fixture.loginAs("admin", adminPassword)
		if err := admin.SetCompressionDictionary(1, sample); err != nil {
			t.Fatal(err)
		}
		for _, refused := range []struct {
			number     uint32
			dictionary []byte
		}{{1, sample}, {0, sample}, {2, nil}, {2, make([]byte, 32*1024+1)}} {
			expectStatus(t, admin.SetCompressionDictionary(refused.number, refused.dictionary), statusInvalid)
		}
		expectStatus(t, fixture.one.SetCompressionDictionary(2, sample), statusForbidden)
		value := bytes.Repeat(bytes.ReplaceAll(sample, []byte("alpha"), []byte("gamma")), 3)
		version := must(fixture.one.Put([]byte("shaped"), value))(t)
		entry, _, err := fixture.one.Get([]byte("shaped"))
		expectEqual(t, []any{entry, err}, []any{client.Entry{Key: []byte("shaped"), Value: value, Version: version, HasValue: true}, nil})
	})
}

func TestClientsCertificateChecks(t *testing.T) {
	forEachClientFixture(t, func(t *testing.T, fixture clientFixture) {
		other := t.TempDir()
		newCertificate(t, other)
		_, port, _ := strings.Cut(fixture.address, ":")
		for _, wrong := range [][2]string{{fixture.address, filepath.Join(other, "certificate.pem")}, {"localhost:" + port, fixture.certificate}} {
			_, err := fixture.dial(t, wrong[0], wrong[1], "one", "the password of one")
			var unverified *tls.CertificateVerificationError
			if !errors.As(err, &unverified) {
				t.Fatalf("the login at %s got the error %v", wrong[0], err)
			}
		}
	})
}
