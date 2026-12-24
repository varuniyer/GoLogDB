package main

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"GoLogDB/store"
)

// attempt sends a first frame on a new connection and returns the reply.
func attempt(t *testing.T, address string, frame []byte) []byte {
	t.Helper()
	reply, err := connect(t, address, nil).call(frame)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

// requireEnd requires that the server ends the connection within a second.
func (client *testClient) requireEnd(t *testing.T) {
	t.Helper()
	client.socket.SetReadDeadline(time.Now().Add(time.Second))
	if reply, err := client.receive(); err != io.EOF && !strings.Contains(fmt.Sprint(err), "reset") {
		t.Fatalf("the connection stays open and answers %q, %v", reply, err)
	}
}

func TestCredentialsChangeWhileTheServerRuns(t *testing.T) {
	opened, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	_, address := serveStore(t, opened, nil, keepLimits)
	admin := login(t, address, nil, adminName, adminPassword)
	failed := []byte{statusAuthenticationFailed}
	if reply := attempt(t, address, helloFrame("one", "first")); !bytes.Equal(reply, failed) {
		t.Fatalf("a login before the credential exists answers %q", reply)
	}
	admin.must(t, statusOK, setCredentialRequest("one", "first"))
	admin.must(t, statusOK, setCredentialRequest("two", "other"))
	one, idle, two := login(t, address, nil, "one", "first"), login(t, address, nil, "one", "first"), login(t, address, nil, "two", "other")
	one.must(t, statusOK, putRequest("k", "kept"))
	for _, wrong := range [][]byte{helloFrame("one", "other"), helloFrame("one", ""), helloFrame("two", "first"), helloFrame("", "first"), helloFrame(adminName, "first")} {
		if reply := attempt(t, address, wrong); !bytes.Equal(reply, failed) {
			t.Fatalf("the login %q answers %q", wrong, reply)
		}
	}
	admin.must(t, statusOK, setCredentialRequest("one", "second"))
	one.requireEnd(t)
	idle.requireEnd(t)
	if reply := attempt(t, address, helloFrame("one", "first")); !bytes.Equal(reply, failed) {
		t.Fatalf("the replaced password answers %q", reply)
	}
	one = login(t, address, nil, "one", "second")
	if value, _, _ := one.get(t, "k"); value != "kept" {
		t.Fatalf("after the password change k holds %q", value)
	}
	if frameFields := admin.must(t, statusOK, []byte{operationListCredentials}); frameFields.uint32() != 2 || string(frameFields.bytes()) != "one" || string(frameFields.bytes()) != "two" || len(frameFields.rest) != 0 {
		t.Fatal("the list holds other names than one and two")
	}
	admin.must(t, statusInvalid, appendBytes([]byte{operationDeleteProjectKeys}, []byte("one")))
	if existed := admin.must(t, statusOK, appendBytes([]byte{operationDeleteCredential}, []byte("one"))).byte(); existed != 1 {
		t.Fatal("the deletion reports that the credential was absent")
	}
	one.requireEnd(t)
	if existed := admin.must(t, statusOK, appendBytes([]byte{operationDeleteCredential}, []byte("one"))).byte(); existed != 0 {
		t.Fatal("a second deletion reports that the credential existed")
	}
	if reply := attempt(t, address, helloFrame("one", "second")); !bytes.Equal(reply, failed) {
		t.Fatalf("the deleted credential answers %q", reply)
	}
	// The deleted credential's key stays until the administrative credential deletes the project's keys.
	admin.must(t, statusOK, setCredentialRequest("one", "third"))
	if value, _, _ := login(t, address, nil, "one", "third").get(t, "k"); value != "kept" {
		t.Fatalf("a new credential of the project reads k as %q", value)
	}
	admin.must(t, statusOK, appendBytes([]byte{operationDeleteCredential}, []byte("one")))
	two.must(t, statusOK, putRequest("k", "of two"))
	if deleted := admin.must(t, statusOK, appendBytes([]byte{operationDeleteProjectKeys}, []byte("one"))).uint64(); deleted != 1 {
		t.Fatalf("the deletion of the project's keys counts %d", deleted)
	}
	if deleted := admin.must(t, statusOK, appendBytes([]byte{operationDeleteProjectKeys}, []byte("one"))).uint64(); deleted != 0 {
		t.Fatalf("a second deletion of the project's keys counts %d", deleted)
	}
	admin.must(t, statusOK, setCredentialRequest("one", "fourth"))
	if _, _, found := login(t, address, nil, "one", "fourth").get(t, "k"); found {
		t.Fatal("a deleted key of the project is found")
	}
	for _, name := range []string{"", adminName, replicationName, "One", "a b", "a\x00", "a/b", string(bytes.Repeat([]byte{'a'}, 65))} {
		admin.must(t, statusInvalid, setCredentialRequest(name, "password"))
		admin.must(t, statusInvalid, appendBytes([]byte{operationDeleteCredential}, []byte(name)))
		admin.must(t, statusInvalid, appendBytes([]byte{operationDeleteProjectKeys}, []byte(name)))
	}
	admin.must(t, statusOK, setCredentialRequest(string(bytes.Repeat([]byte{'a'}, 64)), "password"))

	// A second server on the same store reads the credentials that the first one stored.
	_, restarted := serveStore(t, opened, nil, keepLimits)
	if value, _, _ := login(t, restarted, nil, "two", "other").get(t, "k"); value != "of two" {
		t.Fatalf("after the restart k of two holds %q", value)
	}
	login(t, restarted, nil, "one", "fourth")
	if reply := attempt(t, restarted, helloFrame("one", "third")); !bytes.Equal(reply, failed) {
		t.Fatalf("after the restart an earlier password answers %q", reply)
	}
}

func TestDeletingManyKeysOfAProject(t *testing.T) {
	runningServer, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "many")
	other := newProject(t, address, nil, "many2")
	other.must(t, statusOK, putRequest("k", "v"))
	total := 2*deletedKeysPerCommit + 5
	if err := runningServer.store.Update(func(transaction *store.Transaction) error {
		for i := range total {
			transaction.Put(fmt.Appendf(nil, "pmany\x00%d", i), nil)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count := client.must(t, statusOK, countRequest("", groupingNone, 0)).uint64(); count != uint64(total) {
		t.Fatalf("the project counts %d keys", count)
	}
	admin := login(t, address, nil, adminName, adminPassword)
	admin.must(t, statusOK, appendBytes([]byte{operationDeleteCredential}, []byte("many")))
	if deleted := admin.must(t, statusOK, appendBytes([]byte{operationDeleteProjectKeys}, []byte("many"))).uint64(); deleted != uint64(total) {
		t.Fatalf("the deletion counts %d keys", deleted)
	}
	if outside := storedOutside(t, runningServer, "many"); len(outside) != 2 || outside[1] != `"pmany2\x00k"="v"` {
		t.Fatalf("after the deletion the store holds %q", outside)
	}
}

// TestTheAdministrativeAndReplicationCredentialsLogInFromTheirNetworksAlone checks the server's choice with
// connections whose remote addresses the test sets.
func TestTheAdministrativeAndReplicationCredentialsLogInFromTheirNetworksAlone(t *testing.T) {
	runningServer, _ := startPrimary(t, nil, keepLimits)
	networks := []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("2001:db8::/64")}
	runningServer.credentials.adminNetworks, runningServer.credentials.replicationNetworks = networks, networks
	for _, name := range []string{adminName, replicationName} {
		password := map[string]string{adminName: adminPassword, replicationName: replicationPassword}[name]
		for remote, admitted := range map[string]bool{"192.0.2.9:40000": true, "[2001:db8::7]:40000": true, "[::ffff:192.0.2.9]:40000": true,
			"127.0.0.1:40000": false, "198.51.100.1:40000": false, "[2001:db8:1::7]:40000": false} {
			address, err := net.ResolveTCPAddr("tcp", remote)
			if err != nil {
				t.Fatal(err)
			}
			if _, accepted := runningServer.credentials.login(name, password, remoteConnection{address}); accepted != admitted {
				t.Errorf("the login of %s from %s is accepted as %v", name, remote, accepted)
			}
		}
	}
}

// A remoteConnection is a connection that only reports a remote address.
type remoteConnection struct{ address net.Addr }

func (connection remoteConnection) RemoteAddr() net.Addr             { return connection.address }
func (connection remoteConnection) Read([]byte) (int, error)         { return 0, net.ErrClosed }
func (connection remoteConnection) Write([]byte) (int, error)        { return 0, net.ErrClosed }
func (connection remoteConnection) Close() error                     { return nil }
func (connection remoteConnection) LocalAddr() net.Addr              { return connection.address }
func (connection remoteConnection) SetDeadline(time.Time) error      { return nil }
func (connection remoteConnection) SetReadDeadline(time.Time) error  { return nil }
func (connection remoteConnection) SetWriteDeadline(time.Time) error { return nil }

// TestAnUnknownNameCostsAWrongPasswordsTime compares the median times of failed logins. A server that
// skipped the key derivation for an unknown name would answer it in a fraction of the other's time.
func TestAnUnknownNameCostsAWrongPasswordsTime(t *testing.T) {
	// The test uses enough iterations that the derivation sets each login's time.
	defer func(lowered int) { hashIterations = lowered }(hashIterations)
	hashIterations = 300_000
	_, address := startServer(t, nil, keepLimits)
	newProject(t, address, nil, "known")
	times := map[string][]time.Duration{}
	// Each round logs in once under each name, so a change in the machine's load reaches all three alike.
	for i := range 41 {
		for _, name := range []string{"known", "unknown", adminName} {
			client := connect(t, address, nil)
			start := time.Now()
			if reply, err := client.call(helloFrame(name, fmt.Sprint("wrong", i))); err != nil || !bytes.Equal(reply, []byte{statusAuthenticationFailed}) {
				t.Fatalf("the login answers %q, %v", reply, err)
			}
			times[name] = append(times[name], time.Since(start))
			client.socket.Close()
		}
	}
	median := func(name string) time.Duration {
		slices.Sort(times[name])
		return times[name][20]
	}
	known, unknown, administrative := median("known"), median("unknown"), median(adminName)
	t.Logf("A wrong password takes %v for a project, %v for an unknown name, and %v for the administrative name.", known, unknown, administrative)
	for name, taken := range map[string]time.Duration{"an unknown name": unknown, "the administrative name": administrative} {
		if taken < known*2/3 || taken > known*3/2 {
			t.Errorf("a failed login of %s takes %v, and one of a project takes %v", name, taken, known)
		}
	}
}

// TestAProjectRangeStaysInsideItsPrefix scans random ranges for two projects whose names share a
// prefix and whose keys hold 0xff bytes, and requires the ranges to list the project's own keys.
func TestAProjectRangeStaysInsideItsPrefix(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	keys := []string{"", "\x00", "k", "k\x00", "\xff", "\xff\xff", "\xff\xff\xff"}
	bounds := append([]string{"\xff\xff\xff\xff", "\x01", "l"}, keys...)
	projects := map[string]*testClient{}
	for _, name := range []string{"a", "ab", "b"} {
		projects[name] = newProject(t, address, nil, name)
		for _, key := range keys {
			projects[name].must(t, statusOK, putRequest(key, name))
		}
	}
	random := rand.New(rand.NewPCG(7, 7))
	for range 2000 {
		name := []string{"a", "ab", "b"}[random.IntN(3)]
		start, end := bounds[random.IntN(len(bounds))], ""
		if random.IntN(3) > 0 {
			end = bounds[random.IntN(len(bounds))]
		}
		flags := []byte{0, flagReverse, flagResume, flagResume | flagReverse}[random.IntN(4)]
		after := bounds[random.IntN(len(bounds))]
		if flags&flagResume == 0 {
			after = ""
		}
		var expected []string
		for _, key := range slices.Sorted(slices.Values(keys)) {
			if key >= start && (end == "" || key < end) && (flags&flagResume == 0 || flags&flagReverse == 0 && key > after || flags&flagReverse != 0 && key < after) {
				expected = append(expected, key)
			}
		}
		if flags&flagReverse != 0 {
			slices.Reverse(expected)
		}
		listed, _ := projects[name].rangeScan(t, start, end, flags, after, everything)
		if !slices.Equal(listed.keys, expected) || listed.more {
			t.Fatalf("the range scan of %s from %q to %q with flags %d after %q lists %q, and the project's keys give %q", name, start, end, flags, after, listed.keys, expected)
		}
		for _, value := range listed.values {
			if value != name {
				t.Fatalf("the range scan of %s lists the value %q of another project", name, value)
			}
		}
	}
	admin := login(t, address, nil, adminName, adminPassword)
	admin.must(t, statusForbidden, rangeScanRequest("", "", 0, "", everything))
}

// TestAProjectRangeDeleteStaysInsideItsPrefix deletes random ranges for one of three projects whose
// names share a prefix and whose keys hold 0xff bytes, and requires every project's keys to match a model.
func TestAProjectRangeDeleteStaysInsideItsPrefix(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	keys := []string{"", "\x00", "k", "k\x00", "\xff", "\xff\xff", "\xff\xff\xff"}
	bounds := append([]string{"\xff\xff\xff\xff", "\x01", "l"}, keys...)
	names := []string{"a", "ab", "b"}
	projects, models := map[string]*testClient{}, map[string]map[string]bool{}
	random := rand.New(rand.NewPCG(8, 8))
	for round := range 300 {
		for _, name := range names {
			if projects[name] == nil {
				projects[name] = newProject(t, address, nil, name)
				models[name] = map[string]bool{}
			}
			for _, key := range keys {
				projects[name].must(t, statusOK, putRequest(key, name))
				models[name][key] = true
			}
		}
		name := names[random.IntN(3)]
		start, end, limit := bounds[random.IntN(len(bounds))], bounds[random.IntN(len(bounds))], uint32(random.IntN(9))
		if random.IntN(3) == 0 {
			end = ""
		}
		var expected []string
		for _, key := range slices.Sorted(maps.Keys(models[name])) {
			if key >= start && (end == "" || key < end) {
				expected = append(expected, key)
			}
		}
		expected = expected[:min(int(limit), len(expected))]
		done := projects[name].deleteRange(t, start, end, limit)
		for _, key := range expected {
			delete(models[name], key)
		}
		if done.deleted != uint64(len(expected)) || done.deleted > 0 && done.last != expected[len(expected)-1] || done.deleted == 0 && done.last != "" {
			t.Fatalf("round %d: the range delete of %s from %q to %q with limit %d deleted %d keys, and the model holds %q", round, name, start, end, limit, done.deleted, expected)
		}
		for _, other := range names {
			listed, _ := projects[other].rangeScan(t, "", "", flagKeysOnly, "", everything)
			if !slices.Equal(listed.keys, slices.Sorted(maps.Keys(models[other]))) {
				t.Fatalf("round %d: after the range delete of %s the project %s lists %q", round, name, other, listed.keys)
			}
		}
	}
	admin := login(t, address, nil, adminName, adminPassword)
	admin.must(t, statusForbidden, rangeDeleteRequest("", "", everything))
}

// TestTheReplicationCredentialSendsTheStreamAlone requires the replication credential to log in, to send the
// stream request, and to get Forbidden for every other request, and the other credentials to get Forbidden for the stream.
func TestTheReplicationCredentialSendsTheStreamAlone(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	project := newProject(t, address, nil, "one")
	project.must(t, statusOK, putRequest("k", "v"))
	replication := login(t, address, nil, replicationName, replicationPassword)
	replication.must(t, statusOK, streamRequest(0, 0, nil))
	for _, body := range definedRequests {
		if !isStream(body[0]) {
			replication.must(t, statusForbidden, body)
		}
	}
	// The connection stays open after each refusal.
	replication.must(t, statusOK, streamRequest(0, 0, nil))
	project.must(t, statusForbidden, streamRequest(0, 0, nil))
	login(t, address, nil, adminName, adminPassword).must(t, statusForbidden, streamRequest(0, 0, nil))
	// The credential's password and name are its own.
	for _, wrong := range [][]byte{helloFrame(replicationName, adminPassword), helloFrame(replicationName, ""), helloFrame(adminName, replicationPassword),
		helloFrame("one", replicationPassword), helloFrame(replicationName, "one password")} {
		if reply := attempt(t, address, wrong); !bytes.Equal(reply, []byte{statusAuthenticationFailed}) {
			t.Errorf("the login %q answers %q", wrong, reply)
		}
	}
	admin := login(t, address, nil, adminName, adminPassword)
	admin.must(t, statusInvalid, setCredentialRequest(replicationName, "password"))
	admin.must(t, statusInvalid, appendBytes([]byte{operationDeleteCredential}, []byte(replicationName)))
	admin.must(t, statusInvalid, appendBytes([]byte{operationDeleteProjectKeys}, []byte(replicationName)))
}

// TestAServerWithoutReplicationAdmitsNoReplica requires the name to fail as an unknown name does, and
// requires a project of that name to stop a server that admits replicas.
func TestAServerWithoutReplicationAdmitsNoReplica(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	if reply := attempt(t, address, helloFrame(replicationName, replicationPassword)); !bytes.Equal(reply, []byte{statusAuthenticationFailed}) {
		t.Fatalf("the replication login on a server without the credential answers %q", reply)
	}
	opened, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	hash, _ := hashPassword("older")
	if err := opened.Update(func(transaction *store.Transaction) error {
		transaction.Put([]byte(credentialKeyStart+replicationName), []byte(hash))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runningServer, _ := serveStore(t, opened, nil, keepLimits)
	check, _ := readPasswordHash(hash)
	if err := runningServer.admitReplication(check, nil); err == nil {
		t.Fatal("a server with a project named replication admitted replicas")
	}
}
