package main

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestTheBinariesAcknowledgeAWriteOnlyOnceTheReplicaHoldsIt runs a primary with -synchronous-replicas 1 and a
// replica with -replica-synchronous as processes. After the primary answers OK, the primary is killed, the replica
// is promoted, and the promoted server holds the write.
func TestTheBinariesAcknowledgeAWriteOnlyOnceTheReplicaHoldsIt(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	writeFile := func(name, content string) string {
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
	primary, primaryAddress := runBinary(t, built, "-data-directory", filepath.Join(directory, "primary"), "-admin-password-hash", adminFile,
		"-certificate", certificate, "-key", filepath.Join(directory, "key.pem"), "-replication-password-hash", replicationFile, "-synchronous-replicas", "1")
	admin := login(t, primaryAddress, clientTLS, adminName, adminPassword)
	admin.must(t, statusTooFewReplicas, setCredentialRequest("one", "one password"))
	replicaDirectory := filepath.Join(directory, "replica")
	replicaProcess, _ := runBinary(t, built, "-data-directory", replicaDirectory, "-admin-password-hash", adminFile, "-replica-of", primaryAddress,
		"-replica-password-file", passwordFile, "-replica-certificate-authority-file", certificate, "-replica-synchronous")
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if reply, err := admin.call(setCredentialRequest("one", "one password")); err == nil && reply[0] == statusOK {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the primary answered %v, %v for twenty seconds", reply, err)
		}
	}
	client := login(t, primaryAddress, clientTLS, "one", "one password")
	var last uint64
	for _, key := range []string{"a", "b", "c"} {
		reply, err := client.call(putRequest(key, "value of "+key))
		if err != nil || reply[0] != statusOK {
			t.Fatalf("a put answered %v, %v", reply, err)
		}
		last = binary.BigEndian.Uint64(reply[1:])
	}
	// The replica recorded the state that the primary reported, and the primary's reply came after the replica's sync.
	state, found, err := readSynchronousState(replicaDirectory)
	if err != nil || !found || state.state != 2 || state.required != 1 || state.counted != 1 {
		t.Fatalf("the replica's state file holds %v, %v, %v", state, found, err)
	}
	primary.Process.Kill()
	primary.Wait()
	replicaProcess.Process.Kill()
	replicaProcess.Wait()
	if printed, logged, status := run(t, built, "promote", "-data-directory", replicaDirectory); status != 0 {
		t.Fatalf("promote printed %q and logged %q with status %d", printed, logged, status)
	}
	_, promoted := runBinary(t, built, "-data-directory", replicaDirectory, "-admin-password-hash", adminFile)
	reader := login(t, promoted, nil, "one", "one password")
	if value, version, found := reader.get(t, "c"); !found || value != "value of c" || version != last {
		t.Fatalf("the promoted server holds c as %q at %d, %v, and the last acknowledged write is %d", value, version, found, last)
	}
}
