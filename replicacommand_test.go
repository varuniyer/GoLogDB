package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// waitForKey requires a project's key on a server to hold a value within ten seconds.
func waitForKey(t *testing.T, address, key, value string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if connected := connect(t, address, nil); connected != nil {
			reply, err := connected.call(helloFrame("one", "one password"))
			if err == nil && len(reply) == 1 && reply[0] == statusOK {
				if held, _, _ := connected.get(t, key); held == value {
					return
				}
			}
		}
	}
	t.Fatalf("the server at %s does not hold %s as %q within ten seconds", address, key, value)
}

// TestTheBinaryReplicatesRestartsAndPromotes runs a primary over TLS and a replica of it as processes. It kills
// the replica, starts it again, checks that its directory refuses a start without -replica-of, promotes it, and writes
// to it as a primary.
func TestTheBinaryReplicatesRestartsAndPromotes(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	writeFile := func(name string, content string) string {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	adminHash, err := hashPassword(adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	replicationHash, err := hashPassword(replicationPassword)
	if err != nil {
		t.Fatal(err)
	}
	adminFile, replicationFile, passwordFile := writeFile("admin-hash", adminHash), writeFile("replication-hash", replicationHash), writeFile("password", replicationPassword+"\n")
	_, clientTLS := newCertificate(t, directory)
	certificate := filepath.Join(directory, "certificate.pem")
	_, primaryAddress := runBinary(t, built, "-data-directory", filepath.Join(directory, "primary"), "-admin-password-hash", adminFile,
		"-certificate", certificate, "-key", filepath.Join(directory, "key.pem"), "-replication-password-hash", replicationFile)
	client := newProject(t, primaryAddress, clientTLS, "one")
	client.must(t, statusOK, putRequest("first", "1"))
	replicaDirectory := filepath.Join(directory, "replica")
	replicaArguments := []string{"-data-directory", replicaDirectory, "-admin-password-hash", adminFile, "-replica-of", primaryAddress, "-replica-password-file", passwordFile, "-replica-certificate-authority-file", certificate}
	process, address := runBinary(t, built, replicaArguments...)
	waitForKey(t, address, "first", "1")
	reader := login(t, address, nil, "one", "one password")
	reader.must(t, statusReplica, putRequest("first", "changed"))
	if held, err := os.ReadFile(filepath.Join(replicaDirectory, roleFile)); err != nil || string(held) != roleText {
		t.Fatalf("the replica's directory holds the role file %q, %v", held, err)
	}
	// The replica ends without a signal handler's help, and a restart resumes where its log ends.
	process.Process.Kill()
	process.Wait()
	last := client.must(t, statusOK, putRequest("second", "2")).uint64()
	restarted, address := runBinary(t, built, replicaArguments...)
	waitForKey(t, address, "second", "2")
	reader = login(t, address, nil, "one", "one password")
	if want, got := client.scan(t, "", 0, "", everything), reader.scan(t, "", 0, "", everything); !slices.Equal(want.keys, got.keys) || !slices.Equal(want.values, got.values) {
		t.Fatalf("the primary lists %q and %q, and the replica %q and %q", want.keys, want.values, got.keys, got.values)
	}
	restarted.Process.Kill()
	restarted.Wait()
	if _, logged, status := run(t, built, "-data-directory", replicaDirectory, "-admin-password-hash", adminFile, "-listen", "127.0.0.1:0"); status == 0 || !strings.Contains(logged, "promote") {
		t.Fatalf("the replica's directory without -replica-of ended with status %d and %q", status, logged)
	}
	if _, logged, status := run(t, built, "promote", "-data-directory", filepath.Join(directory, "primary")); status == 0 {
		t.Fatalf("promote took a primary's directory and logged %q", logged)
	}
	if _, logged, status := run(t, built, "promote", "-data-directory", replicaDirectory); status == 0 || !strings.Contains(logged, "-accept-loss") {
		t.Fatalf("promote of a replica with no state file ended with status %d and %q", status, logged)
	}
	if printed, logged, status := run(t, built, "promote", "-data-directory", replicaDirectory, "-accept-loss"); status != 0 || !strings.Contains(printed, "primary's directory") {
		t.Fatalf("promote printed %q and logged %q with status %d", printed, logged, status)
	}
	if _, err := os.Stat(filepath.Join(replicaDirectory, roleFile)); err == nil {
		t.Fatal("promote left the role file")
	}
	_, promoted := runBinary(t, built, "-data-directory", replicaDirectory, "-admin-password-hash", adminFile)
	writer := login(t, promoted, nil, "one", "one password")
	if next := writer.must(t, statusOK, putRequest("third", "3")).uint64(); next != last+1 {
		t.Fatalf("a write to the promoted server takes the version %d, and the primary's last was %d", next, last)
	}
	if held, _, _ := writer.get(t, "second"); held != "2" {
		t.Fatalf("the promoted server holds second as %q", held)
	}
	if _, logged, status := run(t, built, append([]string{"-listen", "127.0.0.1:0"}, replicaArguments...)...); status == 0 || !strings.Contains(logged, "holds files") {
		t.Fatalf("-replica-of on a promoted directory ended with status %d and %q", status, logged)
	}
	readableByOthers := writeFile("loose", replicationPassword)
	os.Chmod(readableByOthers, 0o644)
	empty := filepath.Join(directory, "empty")
	os.Mkdir(empty, 0o700)
	if _, logged, status := run(t, built, "-data-directory", empty, "-admin-password-hash", adminFile, "-replica-of", primaryAddress, "-replica-password-file", readableByOthers, "-listen", "127.0.0.1:0"); status == 0 || !strings.Contains(logged, "0600") {
		t.Fatalf("a password file with group access ended with status %d and %q", status, logged)
	}
	if entries, _ := os.ReadDir(empty); len(entries) != 0 {
		t.Fatalf("a replica that refused its password file left %d files in its directory", len(entries))
	}
	for _, arguments := range [][]string{
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replica-of", primaryAddress},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replica-password-file", passwordFile},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replica-of", primaryAddress, "-replica-password-file", passwordFile, "-replication-password-hash", replicationFile},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replica-certificate-authority-file", certificate},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replica-synchronous"},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-synchronous-replicas", "1"},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replication-password-hash", replicationFile, "-synchronous-replicas", "-1"},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replication-password-hash", replicationFile, "-synchronous-replicas", "0"},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replication-password-hash", replicationFile, "-synchronous-timeout", "5s"},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replication-password-hash", replicationFile, "-synchronous-replicas", "1", "-synchronous-timeout", "0s"},
		{"-data-directory", empty, "-admin-password-hash", adminFile, "-replica-of", primaryAddress, "-replica-password-file", passwordFile, "-synchronous-replicas", "1"},
	} {
		if _, _, status := run(t, built, arguments...); status != 2 {
			t.Errorf("the flags %v ended with status %d, and the test expects 2", arguments, status)
		}
	}
}
