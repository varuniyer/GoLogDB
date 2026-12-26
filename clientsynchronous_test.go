package main

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"GoLogDB/client"
)

func TestClientsTooFewReplicasThenUnconfirmedWrite(t *testing.T) {
	built := buildBinary(t)
	forEachClient(t, func(t *testing.T, dial dialer) {
		directory := t.TempDir()
		path := func(name string) string { return filepath.Join(directory, name) }
		const replicationPassword = "the replication password"
		for name, password := range map[string]string{"admin-hash": adminPassword, "replication-hash": replicationPassword} {
			hash, err := hashPassword(password)
			expectEqual(t, err, nil)
			expectEqual(t, os.WriteFile(path(name), []byte(hash+"\n"), 0o600), nil)
		}
		expectEqual(t, os.WriteFile(path("password"), []byte(replicationPassword+"\n"), 0o600), nil)
		newCertificate(t, directory)
		_, address := runBinary(t, built, "-data-directory", path("data"), "-admin-password-hash", path("admin-hash"),
			"-certificate", path("certificate.pem"), "-key", path("key.pem"), "-replication-password-hash", path("replication-hash"),
			"-synchronous-replicas", "1", "-synchronous-timeout", "1s")
		admin := mustDial(t, dial, address, path("certificate.pem"), "admin", adminPassword)
		var tooFew *client.TooFewReplicas
		err := admin.SetCredential("one", "the password of one")
		expectEqual(t, errors.As(err, &tooFew), true)
		replica, _ := runBinary(t, built, "-data-directory", path("replica"), "-admin-password-hash", path("admin-hash"),
			"-replica-of", address, "-replica-password-file", path("password"),
			"-replica-certificate-authority-file", path("certificate.pem"), "-replica-synchronous")
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			err := admin.SetCredential("one", "the password of one")
			if err == nil {
				break
			}
			expectStatus(t, err, statusTooFewReplicas)
			if time.Now().After(deadline) {
				t.Fatal("the replica stayed behind: ", err)
			}
		}
		one := mustDial(t, dial, address, path("certificate.pem"), "one", "the password of one")
		must(one.Put([]byte("confirmed"), []byte("1")))(t)
		expectEqual(t, replica.Process.Signal(syscall.SIGSTOP), nil)
		defer replica.Process.Signal(syscall.SIGCONT)
		_, err = one.Put([]byte("unconfirmed"), []byte("2"))
		var unconfirmed *client.UnconfirmedWrite
		if !errors.As(err, &unconfirmed) {
			t.Fatal("the put with a stopped replica answered ", err)
		}
		expectStatus(t, err, statusUnconfirmed)
		expectEqual(t, unconfirmed.Sequence, must(one.Sequence())(t))
		entry, _, err := one.Get([]byte("unconfirmed"))
		expectEqual(t, []any{entry, err}, []any{client.Entry{Key: []byte("unconfirmed"), Value: []byte("2"), Version: unconfirmed.Sequence, HasValue: true}, nil})
	})
}
