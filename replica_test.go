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

	"GoLogDB/store"
)

// A running replica is a replica server on a directory, with its connection to a primary.
type runningReplica struct {
	directory string
	server    *server
	address   string
	replica   *replica
	store     *store.Store
	stop      context.CancelFunc
	ended     chan error
}

// startReplica serves a replica of the primary at primaryAddress on directory. The replica reaches a
// loopback address in plain TCP unless replicaCertificateAuthorityFile names a certificate file.
func startReplica(t *testing.T, directory, primaryAddress, replicaCertificateAuthorityFile string) *runningReplica {
	t.Helper()
	return startReplicaOf(t, directory, primaryAddress, replicaCertificateAuthorityFile, false)
}

// startReplicaOf serves a replica that sends operation 21 when synchronous is set.
func startReplicaOf(t *testing.T, directory, primaryAddress, replicaCertificateAuthorityFile string, synchronous bool) *runningReplica {
	t.Helper()
	opened, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	running := &runningReplica{store: opened, directory: directory, ended: make(chan error, 1)}
	t.Cleanup(func() { running.stop(); opened.Close() })
	running.server, running.address = serveStore(t, opened, nil, keepLimits)
	running.server.replica = true
	if running.replica, err = newReplica(running.server, opened, primaryAddress, replicationName, replicationPassword, replicaCertificateAuthorityFile); err != nil {
		t.Fatal(err)
	}
	if synchronous {
		running.replica.synchronous, running.replica.directory = true, directory
		if running.replica.identity, err = loadIdentity(directory); err != nil {
			t.Fatal(err)
		}
	}
	var ctx context.Context
	ctx, running.stop = context.WithCancel(context.Background())
	go func() { running.ended <- running.replica.run(ctx) }()
	return running
}

// waitFor requires that a replica's store reaches the sequence number within ten seconds.
func (replicaRun *runningReplica) waitFor(t *testing.T, sequence uint64) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if position, err := replicaRun.store.LogPosition(); err == nil && position.Sequence >= sequence {
			return
		}
	}
	position, _ := replicaRun.store.LogPosition()
	t.Fatalf("the replica is at sequence %d after ten seconds, and the test waits for %d", position.Sequence, sequence)
}

func TestAReplicaServesTheReadsOfItsPrimary(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	for i := range 20 {
		client.must(t, statusOK, putRequest(fmt.Sprint("k", i), fmt.Sprint("v", i)))
	}
	running := startReplica(t, t.TempDir(), address, "")
	last := client.must(t, statusOK, putRequest("last", "value")).uint64()
	running.waitFor(t, last)
	reader := login(t, running.address, nil, "one", "one password")
	if listed := reader.scan(t, "", 0, "", everything); len(listed.keys) != 21 || listed.keys[0] != "k0" {
		t.Fatalf("the replica lists %q", listed.keys)
	}
	if value, version, found := reader.get(t, "last"); value != "value" || version != last || !found {
		t.Fatalf("the replica reads last as %q at %d, %v", value, version, found)
	}
	if count := reader.must(t, statusOK, countRequest("k", groupingNone, 0)).uint64(); count != 20 {
		t.Fatalf("the replica counts %d keys that start with k", count)
	}
	// Each write and administrative request gets the status Replica, and the connection stays open.
	admin := login(t, running.address, nil, adminName, adminPassword)
	for _, body := range definedRequests {
		switch {
		case isStream(body[0]):
			reader.must(t, statusForbidden, body)
		case body[0] >= operationSetCredential:
			admin.must(t, statusReplica, body)
		case isWrite(body[0]):
			reader.must(t, statusReplica, body)
		}
	}
	reader.must(t, statusReplica, putRequest("k0", "changed"))
	if value, _, _ := reader.get(t, "k0"); value != "v0" {
		t.Fatalf("a refused put left k0 as %q", value)
	}
	// A second write reaches the primary and then the replica.
	again := client.must(t, statusOK, putRequest("k0", "again")).uint64()
	running.waitFor(t, again)
	if value, _, _ := reader.get(t, "k0"); value != "again" {
		t.Fatalf("the replica reads k0 as %q", value)
	}
}

func TestAReplicaReplicatesACheckpointOfItsPrimary(t *testing.T) {
	primary, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	running := startReplica(t, t.TempDir(), address, "")
	var last uint64
	for round := range 5 {
		for i := range 30 {
			last = client.must(t, statusOK, putRequest(fmt.Sprint("k", i%7), strings.Repeat(fmt.Sprint(round), 100+i))).uint64()
		}
		if err := primary.store.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		last = client.must(t, statusOK, putRequest("after", fmt.Sprint(round))).uint64()
		running.waitFor(t, last)
	}
	want, got := client.scan(t, "", 0, "", everything), login(t, running.address, nil, "one", "one password").scan(t, "", 0, "", everything)
	if !slices.Equal(want.keys, got.keys) || !slices.Equal(want.values, got.values) || len(got.keys) != 8 {
		t.Fatalf("the primary lists %q and the replica %q", want.keys, got.keys)
	}
	primaryPosition, _ := primary.store.LogPosition()
	if position, _ := running.store.LogPosition(); position.Segment != primaryPosition.Segment || position.Segment != 5 || position.Size != primaryPosition.Size {
		t.Fatalf("the replica is at segment %d, size %d, and the primary at %d, %d", position.Segment, position.Size, primaryPosition.Segment, primaryPosition.Size)
	}
}

// TestAReplicaCopiesACheckpoint starts a replica after its primary trimmed the log, once for an empty directory
// and once for a replica that fell behind, so it copies the primary's checkpoint and then follows the log.
func TestAReplicaCopiesACheckpoint(t *testing.T) {
	opened, err := store.Open(t.TempDir(), store.Options{CacheBytes: 1 << 20, CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { opened.Close() })
	server, address := serveStore(t, opened, nil, keepLimits)
	admitReplicas(t, server)
	client := newProject(t, address, nil, "one")
	trim := func(round int) {
		// Values of several stream replies make the checkpoint's image take several reads.
		for i := range 8 {
			client.must(t, statusOK, putRequest(fmt.Sprint("big", i), strings.Repeat(fmt.Sprint(round), 1<<20+i)))
		}
		if err := opened.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	trim(0)
	directory := t.TempDir()
	for round := 1; round <= 2; round++ {
		running := startReplica(t, directory, address, "")
		last := client.must(t, statusOK, putRequest("after", fmt.Sprint(round))).uint64()
		running.waitFor(t, last)
		reader := login(t, running.address, nil, "one", "one password")
		if value, _, _ := reader.get(t, "big7"); value != strings.Repeat(fmt.Sprint(round-1), 1<<20+7) {
			t.Fatalf("round %d: the replica reads %d bytes", round, len(value))
		}
		if position, _ := running.store.LogPosition(); position.Segment != uint32(round) {
			t.Fatalf("round %d: the replica is at segment %d", round, position.Segment)
		}
		running.stop()
		<-running.ended
		running.store.Close()
		trim(round)
	}
}

func TestAReplicaLoadsTheCredentialsThatItsPrimaryChanges(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	admin := login(t, address, nil, adminName, adminPassword)
	running := startReplica(t, t.TempDir(), address, "")
	admin.must(t, statusOK, setCredentialRequest("one", "first"))
	admin.must(t, statusOK, setCredentialRequest("two", "other"))
	last := login(t, address, nil, "one", "first").must(t, statusOK, putRequest("k", "v")).uint64()
	running.waitFor(t, last)
	one, two := login(t, running.address, nil, "one", "first"), login(t, running.address, nil, "two", "other")
	if value, _, _ := one.get(t, "k"); value != "v" {
		t.Fatalf("the replica reads k as %q", value)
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
		t.Fatalf("the replaced password answers %q on the replica", reply)
	}
	if reply := attempt(t, running.address, helloFrame("two", "other")); !bytes.Equal(reply, []byte{statusAuthenticationFailed}) {
		t.Fatalf("the deleted credential answers %q on the replica", reply)
	}
}

func TestAReplicaResumesAfterARestart(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	directory := t.TempDir()
	first := startReplica(t, directory, address, "")
	last := client.must(t, statusOK, putRequest("a", "1")).uint64()
	first.waitFor(t, last)
	first.stop()
	first.store.Close()
	last = client.must(t, statusOK, putRequest("b", "2")).uint64()
	second := startReplica(t, directory, address, "")
	second.waitFor(t, last)
	if listed := login(t, second.address, nil, "one", "one password").scan(t, "", 0, "", everything); !slices.Equal(listed.keys, []string{"a", "b"}) {
		t.Fatalf("the restarted replica lists %q", listed.keys)
	}
	if position, _ := second.store.LogPosition(); position.Segment != 0 {
		t.Fatalf("a restart made the replica take the segment %d again", position.Segment)
	}
}

func TestAReplicaStopsWhereItsLogIsNotAPrefix(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("a", "1"))
	client.must(t, statusOK, putRequest("b", "2"))
	directory := t.TempDir()
	// The replica's own commit has the primary's sequence numbers and other bytes.
	own, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	if err := own.Update(func(transaction *store.Transaction) error { transaction.Put([]byte("x"), []byte("own")); return nil }); err != nil {
		t.Fatal(err)
	}
	own.Close()
	running := startReplica(t, directory, address, "")
	select {
	case err := <-running.ended:
		if err == nil || !strings.Contains(err.Error(), "differ from a continuation of the replica's log") {
			t.Fatalf("the replica stopped with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the replica with a log of its own kept running")
	}
}

func TestAReplicaRefusesAPrimaryOfAnOlderSegment(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	directory := t.TempDir()
	// A replica's directory whose checkpoints reached segment 3 meets a primary at segment 0.
	ahead, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := ahead.Update(func(transaction *store.Transaction) error { transaction.Put([]byte("k"), nil); return nil }); err != nil {
			t.Fatal(err)
		}
		if err := ahead.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	ahead.Close()
	running := startReplica(t, directory, address, "")
	select {
	case err := <-running.ended:
		if err == nil || !strings.Contains(err.Error(), "differ from a continuation of the replica's log") {
			t.Fatalf("the replica stopped with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the replica took an older segment's records")
	}
}

func TestAReplicaLogsInOverTLSToTheCertificateItTrusts(t *testing.T) {
	directory := t.TempDir()
	serverTLS, clientTLS := newCertificate(t, directory)
	_, address := startPrimary(t, serverTLS, keepLimits)
	client := newProject(t, address, clientTLS, "one")
	last := client.must(t, statusOK, putRequest("k", "v")).uint64()
	running := startReplica(t, t.TempDir(), address, filepath.Join(directory, "certificate.pem"))
	running.waitFor(t, last)
	// A replica that trusts another certificate fails its login.
	otherDirectory := t.TempDir()
	newCertificate(t, otherDirectory)
	untrustedReplica := startReplica(t, t.TempDir(), address, filepath.Join(otherDirectory, "certificate.pem"))
	time.Sleep(1500 * time.Millisecond)
	if position, _ := untrustedReplica.store.LogPosition(); position.Sequence != 0 || position.Size != 0 {
		t.Fatalf("a replica that trusts another certificate holds sequence %d", position.Sequence)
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
		t.Fatalf("a restart as a replica: %v", err)
	}
	if err := checkDirectoryRole(empty, false); err == nil || !strings.Contains(err.Error(), "promote") {
		t.Fatalf("a replica's directory without -replica-of: %v", err)
	}
	primary := t.TempDir()
	opened, err := store.Open(primary)
	if err != nil {
		t.Fatal(err)
	}
	opened.Close()
	if err := checkDirectoryRole(primary, true); err == nil || !strings.Contains(err.Error(), "holds files") {
		t.Fatalf("-replica-of on a primary's directory: %v", err)
	}
	if err := checkDirectoryRole(primary, false); err != nil {
		t.Fatalf("a primary's directory without -replica-of: %v", err)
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

func TestThePasswordFileOfAReplica(t *testing.T) {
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

func TestAReplicaUsesTLSBeyondTheLoopback(t *testing.T) {
	for address, wantTLS := range map[string]bool{"127.0.0.1:7001": false, "[::1]:7001": false, "192.0.2.1:7001": true, "primary.example:7001": true} {
		replicaUnderTest, err := newReplica(nil, nil, address, replicationName, "x", "")
		if err != nil || (replicaUnderTest.encryption != nil) != wantTLS {
			t.Errorf("%s: TLS is %v, %v", address, replicaUnderTest != nil && replicaUnderTest.encryption != nil, err)
		} else if wantTLS && replicaUnderTest.encryption.ServerName != strings.Split(strings.Trim(address, "[]"), ":")[0] {
			t.Errorf("%s: the server name is %q", address, replicaUnderTest.encryption.ServerName)
		}
	}
	directory := t.TempDir()
	newCertificate(t, directory)
	if replicaUnderTest, err := newReplica(nil, nil, "127.0.0.1:7001", replicationName, "x", filepath.Join(directory, "certificate.pem")); err != nil || replicaUnderTest.encryption == nil || replicaUnderTest.encryption.RootCAs == nil {
		t.Errorf("a certificate file at a loopback address: %v", err)
	}
	empty := filepath.Join(directory, "empty.pem")
	os.WriteFile(empty, nil, 0o600)
	if _, err := newReplica(nil, nil, "127.0.0.1:7001", replicationName, "x", empty); err == nil {
		t.Error("a file without a certificate was accepted")
	}
	if _, err := newReplica(nil, nil, "no port", replicationName, "x", ""); err == nil {
		t.Error("an address without a port was accepted")
	}
}

func TestTwoReplicasHoldTheSameBytes(t *testing.T) {
	primary, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	for i := range 40 {
		client.must(t, statusOK, putRequest(fmt.Sprint("k", i%9), fmt.Sprint(i)))
	}
	firstReplicaRun, secondReplicaRun := startReplica(t, t.TempDir(), address, ""), startReplica(t, t.TempDir(), address, "")
	position, _ := primary.store.LogPosition()
	firstReplicaRun.waitFor(t, position.Sequence)
	secondReplicaRun.waitFor(t, position.Sequence)
	var logs [][]byte
	for _, running := range []*runningReplica{firstReplicaRun, secondReplicaRun} {
		running.stop()
		running.store.Close()
		held, err := os.ReadFile(filepath.Join(running.directory, "00000000.log"))
		if err != nil {
			t.Fatal(err)
		}
		logs = append(logs, held)
	}
	if !bytes.Equal(logs[0], logs[1]) || int64(len(logs[0])) != position.Size {
		t.Fatalf("two replicas hold logs of %d and %d bytes, and the primary's holds %d", len(logs[0]), len(logs[1]), position.Size)
	}
}
