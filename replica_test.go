package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"gologdb/store"
)

// A running follower is a follower server on a directory, with its connection to a primary.
type runningFollower struct {
	directory string
	server    *server
	address   string
	follower  *follower
	store     *store.Store
	stop      context.CancelFunc
	ended     chan error
}

// startFollower serves a follower of the primary at primaryAddress on directory. The follower reaches a
// loopback address in plain TCP unless followCertificateAuthorityFile names a certificate file.
func startFollower(t *testing.T, directory, primaryAddress, followCertificateAuthorityFile string) *runningFollower {
	t.Helper()
	return startFollowerOf(t, directory, primaryAddress, followCertificateAuthorityFile, false)
}

// startFollowerOf serves a follower that sends operation 21 when synchronous is set.
func startFollowerOf(t *testing.T, directory, primaryAddress, followCertificateAuthorityFile string, synchronous bool) *runningFollower {
	t.Helper()
	opened, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	running := &runningFollower{store: opened, directory: directory, ended: make(chan error, 1)}
	t.Cleanup(func() { running.stop(); opened.Close() })
	running.server, running.address = serveStore(t, opened, nil, keepLimits)
	running.server.follower = true
	if running.follower, err = newFollower(running.server, opened, primaryAddress, replicationName, replicationPassword, followCertificateAuthorityFile); err != nil {
		t.Fatal(err)
	}
	if synchronous {
		running.follower.synchronous, running.follower.directory = true, directory
		if running.follower.identity, err = loadIdentity(directory); err != nil {
			t.Fatal(err)
		}
	}
	var ctx context.Context
	ctx, running.stop = context.WithCancel(context.Background())
	go func() { running.ended <- running.follower.run(ctx) }()
	return running
}

// waitFor requires that a follower's store reaches the sequence number within ten seconds.
func (followerRun *runningFollower) waitFor(t *testing.T, sequence uint64) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if position, err := followerRun.store.LogPosition(); err == nil && position.Sequence >= sequence {
			return
		}
	}
	position, _ := followerRun.store.LogPosition()
	t.Fatalf("the follower is at sequence %d after ten seconds, and the test waits for %d", position.Sequence, sequence)
}

func TestAFollowerServesTheReadsOfItsPrimary(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	for i := range 20 {
		client.must(t, statusOK, putRequest(fmt.Sprint("k", i), fmt.Sprint("v", i)))
	}
	running := startFollower(t, t.TempDir(), address, "")
	last := client.must(t, statusOK, putRequest("last", "value")).uint64()
	running.waitFor(t, last)
	reader := login(t, running.address, nil, "one", "one password")
	if listed := reader.scan(t, "", 0, "", everything); len(listed.keys) != 21 || listed.keys[0] != "k0" {
		t.Fatalf("the follower lists %q", listed.keys)
	}
	if value, version, found := reader.get(t, "last"); value != "value" || version != last || !found {
		t.Fatalf("the follower reads last as %q at %d, %v", value, version, found)
	}
	if count := reader.must(t, statusOK, countRequest("k", groupingNone, 0)).uint64(); count != 20 {
		t.Fatalf("the follower counts %d keys that start with k", count)
	}
	// Each write and administrative request gets the status Follower, and the connection stays open.
	admin := login(t, running.address, nil, adminName, adminPassword)
	for _, body := range definedRequests {
		switch {
		case isStream(body[0]):
			reader.must(t, statusForbidden, body)
		case body[0] >= operationSetCredential:
			admin.must(t, statusFollower, body)
		case isWrite(body[0]):
			reader.must(t, statusFollower, body)
		}
	}
	reader.must(t, statusFollower, putRequest("k0", "changed"))
	if value, _, _ := reader.get(t, "k0"); value != "v0" {
		t.Fatalf("a refused put left k0 as %q", value)
	}
	// A second write reaches the primary and then the follower.
	again := client.must(t, statusOK, putRequest("k0", "again")).uint64()
	running.waitFor(t, again)
	if value, _, _ := reader.get(t, "k0"); value != "again" {
		t.Fatalf("the follower reads k0 as %q", value)
	}
}

func TestAFollowerFollowsACompactionOfItsPrimary(t *testing.T) {
	primary, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	running := startFollower(t, t.TempDir(), address, "")
	var last uint64
	for round := range 5 {
		for i := range 30 {
			last = client.must(t, statusOK, putRequest(fmt.Sprint("k", i%7), strings.Repeat(fmt.Sprint(round), 100+i))).uint64()
		}
		if err := primary.store.Compact(); err != nil {
			t.Fatal(err)
		}
		last = client.must(t, statusOK, putRequest("after", fmt.Sprint(round))).uint64()
		running.waitFor(t, last)
	}
	want, got := client.scan(t, "", 0, "", everything), login(t, running.address, nil, "one", "one password").scan(t, "", 0, "", everything)
	if !slices.Equal(want.keys, got.keys) || !slices.Equal(want.values, got.values) || len(got.keys) != 8 {
		t.Fatalf("the primary lists %q and the follower %q", want.keys, got.keys)
	}
	primaryPosition, _ := primary.store.LogPosition()
	if position, _ := running.store.LogPosition(); position.Segment != primaryPosition.Segment || position.Segment != 5 || position.Size != primaryPosition.Size {
		t.Fatalf("the follower is at segment %d, size %d, and the primary at %d, %d", position.Segment, position.Size, primaryPosition.Segment, primaryPosition.Size)
	}
}

func TestAFollowerLoadsTheCredentialsThatItsPrimaryChanges(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	admin := login(t, address, nil, adminName, adminPassword)
	running := startFollower(t, t.TempDir(), address, "")
	admin.must(t, statusOK, setCredentialRequest("one", "first"))
	admin.must(t, statusOK, setCredentialRequest("two", "other"))
	last := login(t, address, nil, "one", "first").must(t, statusOK, putRequest("k", "v")).uint64()
	running.waitFor(t, last)
	one, two := login(t, running.address, nil, "one", "first"), login(t, running.address, nil, "two", "other")
	if value, _, _ := one.get(t, "k"); value != "v" {
		t.Fatalf("the follower reads k as %q", value)
	}
	// A replaced password ends the connections of the earlier one, and a deleted credential ends its own.
	admin.must(t, statusOK, setCredentialRequest("one", "second"))
	admin.must(t, statusOK, appendBytes([]byte{operationDeleteCredential}, []byte("two")))
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if reply := attempt(t, running.address, helloFrame("one", "second")); reply[0] == statusOK {
			break
		}
	}
	one.requireEnd(t)
	two.requireEnd(t)
	if reply := attempt(t, running.address, helloFrame("one", "first")); !bytes.Equal(reply, []byte{statusAuthenticationFailed}) {
		t.Fatalf("the replaced password answers %q on the follower", reply)
	}
	if reply := attempt(t, running.address, helloFrame("two", "other")); !bytes.Equal(reply, []byte{statusAuthenticationFailed}) {
		t.Fatalf("the deleted credential answers %q on the follower", reply)
	}
}

func TestAFollowerResumesAfterARestart(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	directory := t.TempDir()
	first := startFollower(t, directory, address, "")
	last := client.must(t, statusOK, putRequest("a", "1")).uint64()
	first.waitFor(t, last)
	first.stop()
	first.store.Close()
	last = client.must(t, statusOK, putRequest("b", "2")).uint64()
	second := startFollower(t, directory, address, "")
	second.waitFor(t, last)
	if listed := login(t, second.address, nil, "one", "one password").scan(t, "", 0, "", everything); !slices.Equal(listed.keys, []string{"a", "b"}) {
		t.Fatalf("the restarted follower lists %q", listed.keys)
	}
	if position, _ := second.store.LogPosition(); position.Segment != 0 {
		t.Fatalf("a restart made the follower take the segment %d again", position.Segment)
	}
}

func TestAFollowerStopsWhereItsLogIsNotAPrefix(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("a", "1"))
	client.must(t, statusOK, putRequest("b", "2"))
	directory := t.TempDir()
	// The follower's own commit has the primary's sequence numbers and other bytes.
	own, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if err := own.Update(func(transaction *store.Transaction) error { transaction.Put([]byte("x"), []byte("own")); return nil }); err != nil {
		t.Fatal(err)
	}
	own.Close()
	running := startFollower(t, directory, address, "")
	select {
	case err := <-running.ended:
		if err == nil || !strings.Contains(err.Error(), "differ from a continuation of the follower's log") {
			t.Fatalf("the follower stopped with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the follower with a log of its own kept running")
	}
}

func TestAFollowerRefusesAPrimaryOfAnOlderSegment(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	directory := t.TempDir()
	// A follower's directory that holds segment 3 meets a primary at segment 0.
	if err := os.WriteFile(filepath.Join(directory, "00000003.log"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	running := startFollower(t, directory, address, "")
	select {
	case err := <-running.ended:
		if err == nil || !strings.Contains(err.Error(), "older than or equal to") {
			t.Fatalf("the follower stopped with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the follower took an older segment")
	}
}

func TestAFollowerLogsInOverTLSToTheCertificateItTrusts(t *testing.T) {
	directory := t.TempDir()
	serverTLS, clientTLS := newCertificate(t, directory)
	_, address := startPrimary(t, serverTLS, keepLimits)
	client := newProject(t, address, clientTLS, "one")
	last := client.must(t, statusOK, putRequest("k", "v")).uint64()
	running := startFollower(t, t.TempDir(), address, filepath.Join(directory, "certificate.pem"))
	running.waitFor(t, last)
	// A follower that trusts another certificate fails its login.
	otherDirectory := t.TempDir()
	newCertificate(t, otherDirectory)
	untrustedFollower := startFollower(t, t.TempDir(), address, filepath.Join(otherDirectory, "certificate.pem"))
	time.Sleep(1500 * time.Millisecond)
	if position, _ := untrustedFollower.store.LogPosition(); position.Sequence != 0 || position.Size != 0 {
		t.Fatalf("a follower that trusts another certificate holds sequence %d", position.Sequence)
	}
}

func TestADirectoryTakesTheRoleOfItsFirstServer(t *testing.T) {
	empty := t.TempDir()
	if err := checkDirectoryRole(empty, true); err != nil {
		t.Fatal(err)
	}
	if held, err := os.ReadFile(filepath.Join(empty, roleFile)); err != nil || string(held) != roleText {
		t.Fatalf("the role file holds %q, %v", held, err)
	}
	if err := checkDirectoryRole(empty, true); err != nil {
		t.Fatalf("a restart as a follower: %v", err)
	}
	if err := checkDirectoryRole(empty, false); err == nil || !strings.Contains(err.Error(), "promote") {
		t.Fatalf("a follower's directory without -follow: %v", err)
	}
	primary := t.TempDir()
	opened, err := store.Open(primary)
	if err != nil {
		t.Fatal(err)
	}
	opened.Close()
	if err := checkDirectoryRole(primary, true); err == nil || !strings.Contains(err.Error(), "holds files") {
		t.Fatalf("-follow on a primary's directory: %v", err)
	}
	if err := checkDirectoryRole(primary, false); err != nil {
		t.Fatalf("a primary's directory without -follow: %v", err)
	}
	if _, err := os.Stat(filepath.Join(primary, roleFile)); err == nil {
		t.Fatal("a primary's directory took a role file")
	}
	odd := t.TempDir()
	os.WriteFile(filepath.Join(odd, roleFile), []byte("primary\n"), 0o600)
	if err := checkDirectoryRole(odd, false); err == nil {
		t.Fatal("a role file with other content was accepted")
	}
	if err := checkDirectoryRole(filepath.Join(empty, "missing"), true); err == nil {
		t.Fatal("a missing directory was accepted")
	}
}

func TestThePasswordFileOfAFollower(t *testing.T) {
	directory := t.TempDir()
	writeFile := func(name string, mode os.FileMode, content string) string {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		os.Chmod(path, mode)
		return path
	}
	for name, ok := range map[string]struct {
		path string
		want string
		fail bool
	}{
		"a line":                 {writeFile("one", 0o600, "secret\n"), "secret", false},
		"a line with a line end": {writeFile("two", 0o400, "secret\r\nmore"), "secret", false},
		"no line end":            {writeFile("three", 0o600, "secret"), "secret", false},
		"group access":           {writeFile("four", 0o640, "secret\n"), "", true},
		"access for others":      {writeFile("five", 0o604, "secret\n"), "", true},
		"an empty file":          {writeFile("six", 0o600, ""), "", true},
		"an empty first line":    {writeFile("seven", 0o600, "\nsecret\n"), "", true},
		"a directory":            {directory, "", true},
		"a missing file":         {filepath.Join(directory, "missing"), "", true},
	} {
		got, err := readPasswordFile(ok.path)
		if (err != nil) != ok.fail || got != ok.want {
			t.Errorf("%s: the password is %q, %v", name, got, err)
		}
	}
}

func TestAFollowerUsesTLSBeyondTheLoopback(t *testing.T) {
	for address, wantTLS := range map[string]bool{"127.0.0.1:7001": false, "[::1]:7001": false, "192.0.2.1:7001": true, "primary.example:7001": true} {
		followerUnderTest, err := newFollower(nil, nil, address, replicationName, "x", "")
		if err != nil || (followerUnderTest.encryption != nil) != wantTLS {
			t.Errorf("%s: TLS is %v, %v", address, followerUnderTest != nil && followerUnderTest.encryption != nil, err)
		} else if wantTLS && followerUnderTest.encryption.ServerName != strings.Split(strings.Trim(address, "[]"), ":")[0] {
			t.Errorf("%s: the server name is %q", address, followerUnderTest.encryption.ServerName)
		}
	}
	directory := t.TempDir()
	newCertificate(t, directory)
	if followerUnderTest, err := newFollower(nil, nil, "127.0.0.1:7001", replicationName, "x", filepath.Join(directory, "certificate.pem")); err != nil || followerUnderTest.encryption == nil || followerUnderTest.encryption.RootCAs == nil {
		t.Errorf("a certificate file at a loopback address: %v", err)
	}
	empty := filepath.Join(directory, "empty.pem")
	os.WriteFile(empty, nil, 0o600)
	if _, err := newFollower(nil, nil, "127.0.0.1:7001", replicationName, "x", empty); err == nil {
		t.Error("a file without a certificate was accepted")
	}
	if _, err := newFollower(nil, nil, "no port", replicationName, "x", ""); err == nil {
		t.Error("an address without a port was accepted")
	}
}

func TestTwoFollowersHoldTheSameBytes(t *testing.T) {
	primary, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	for i := range 40 {
		client.must(t, statusOK, putRequest(fmt.Sprint("k", i%9), fmt.Sprint(i)))
	}
	firstFollowerRun, secondFollowerRun := startFollower(t, t.TempDir(), address, ""), startFollower(t, t.TempDir(), address, "")
	position, _ := primary.store.LogPosition()
	firstFollowerRun.waitFor(t, position.Sequence)
	secondFollowerRun.waitFor(t, position.Sequence)
	var logs [][]byte
	for _, running := range []*runningFollower{firstFollowerRun, secondFollowerRun} {
		running.stop()
		running.store.Close()
		held, err := os.ReadFile(filepath.Join(running.directory, "00000000.log"))
		if err != nil {
			t.Fatal(err)
		}
		logs = append(logs, held)
	}
	if !bytes.Equal(logs[0], logs[1]) || int64(len(logs[0])) != position.Size {
		t.Fatalf("two followers hold logs of %d and %d bytes, and the primary's holds %d", len(logs[0]), len(logs[1]), position.Size)
	}
}
