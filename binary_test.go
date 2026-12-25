package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// buildBinary compiles the server into a new directory and returns the binary's path.
func buildBinary(t *testing.T) string {
	t.Helper()
	built := filepath.Join(t.TempDir(), "gologdb")
	if printed, err := exec.Command("go", "build", "-o", built, ".").CombinedOutput(); err != nil {
		t.Fatalf("the build failed: %v\n%s", err, printed)
	}
	return built
}

// runBinary starts the server on a free loopback port and returns the process and the address
// that its first log line names.
func runBinary(t *testing.T, built string, arguments ...string) (process *exec.Cmd, address string) {
	t.Helper()
	process = exec.Command(built, append(arguments, "-listen", "127.0.0.1:0")...)
	// The second argument is the data directory, which the server expects to exist.
	if err := os.MkdirAll(arguments[1], 0o700); err != nil {
		t.Fatal(err)
	}
	logged, err := process.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		process.Process.Kill()
		process.Wait()
	})
	line, err := bufio.NewReader(logged).ReadString('\n')
	_, address, found := strings.Cut(strings.TrimSuffix(line, ".\n"), " on ")
	if err != nil || !found {
		t.Fatalf("the server's first log line is %q, %v", line, err)
	}
	return process, address
}

func TestTheBinaryServesTLSUnderAHashThatItPrinted(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	hashing := exec.Command(built, "hash")
	terminalMaster, _, _, _, hash := startHashOnTerminal(t, hashing)
	if _, err := terminalMaster.WriteString(adminPassword + "\n"); err != nil {
		t.Fatal(err)
	}
	if err := hashing.Wait(); err != nil || !strings.HasPrefix(hash.String(), "pbkdf2-sha256$600000$") {
		t.Fatalf("the hash command printed %q, %v", hash, err)
	}
	hashFile := filepath.Join(directory, "hash")
	if err := os.WriteFile(hashFile, hash.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	_, clientTLS := newCertificate(t, directory)
	_, address := runBinary(t, built, "-data-directory", filepath.Join(directory, "data"), "-admin-password-hash", hashFile,
		"-certificate", filepath.Join(directory, "certificate.pem"), "-key", filepath.Join(directory, "key.pem"))
	client := newProject(t, address, clientTLS, "one")
	client.must(t, statusOK, putRequest("k", "v"))
	if value, _, _ := client.get(t, "k"); value != "v" {
		t.Fatalf("k holds %q", value)
	}
	// A client that trusts another certificate refuses the server's.
	_, untrustedCertificateConfig := newCertificate(t, t.TempDir())
	if _, err := tls.Dial("tcp", address, untrustedCertificateConfig); err == nil {
		t.Fatal("a client that trusts another certificate completed the handshake")
	}
	// A plain connection gets nothing that the protocol defines.
	if reply, err := connect(t, address, nil).call(helloFrame(adminName, adminPassword)); err == nil && bytes.Equal(reply, []byte{statusOK}) {
		t.Fatal("the TLS server logged a plain connection in")
	}
	for _, listen := range []string{"0.0.0.0:7001", "192.0.2.1:7001", "[::]:7001", "localhost:7001", ":7001"} {
		refused, err := exec.Command(built, "-data-directory", filepath.Join(directory, "plain"), "-admin-password-hash", hashFile, "-listen", listen).CombinedOutput()
		if err == nil || !strings.Contains(string(refused), "loopback") {
			t.Fatalf("the server without a certificate on %s ended with %v and printed %q", listen, err, refused)
		}
	}
}

// TestKilledServerKeepsEachAcknowledgedWrite kills the server with SIGKILL under load, several
// times, and compares the store after each restart with the replies that the clients received.
func TestKilledServerKeepsEachAcknowledgedWrite(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	hash, err := hashPassword(adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	hashFile := filepath.Join(directory, "hash")
	if err := os.WriteFile(hashFile, []byte(hash), 0o600); err != nil {
		t.Fatal(err)
	}
	const clients, rounds = 24, 6
	// acknowledged holds the number of each client's last put that the server answered with a
	// version, and added the count of such additions to the one counter.
	var acknowledged, versions [clients]atomic.Uint64
	var sent [clients]atomic.Uint64
	var added, addsSent atomic.Int64
	total := uint64(0)
	for round := range rounds {
		process, address := runBinary(t, built, "-data-directory", filepath.Join(directory, "data"), "-admin-password-hash", hashFile)
		if round == 0 {
			login(t, address, nil, adminName, adminPassword).must(t, statusOK, setCredentialRequest("one", "one password"))
		}
		check := login(t, address, nil, "one", "one password")
		for clientNumber := range clients {
			value, version, found := check.get(t, fmt.Sprint("client", clientNumber))
			number, _ := strconv.ParseUint(value, 10, 64)
			if number != acknowledged[clientNumber].Load() && number != sent[clientNumber].Load() || found != (number > 0) || number == acknowledged[clientNumber].Load() && version != versions[clientNumber].Load() {
				t.Fatalf("after the kill %d the key of the client %d holds %q at the version %d, and the server acknowledged the put %d with the version %d",
					round, clientNumber, value, version, acknowledged[clientNumber].Load(), versions[clientNumber].Load())
			}
			acknowledged[clientNumber].Store(number)
			versions[clientNumber].Store(version)
			sent[clientNumber].Store(number)
			total += number
		}
		value, _, _ := check.get(t, "counter")
		counter, _ := strconv.ParseInt(value, 10, 64)
		if counter < added.Load() || counter > addsSent.Load() {
			t.Fatalf("after the kill %d the counter holds %d, and the server acknowledged %d additions of %d sent", round, counter, added.Load(), addsSent.Load())
		}
		added.Store(counter)
		addsSent.Store(counter)
		var writing sync.WaitGroup
		for clientNumber := range clients {
			client := login(t, address, nil, "one", "one password")
			writing.Go(func() {
				for {
					number := sent[clientNumber].Add(1)
					frame, err := client.call(putRequest(fmt.Sprint("client", clientNumber), fmt.Sprint(number)))
					if err != nil || len(frame) != 9 || frame[0] != statusOK {
						return
					}
					versions[clientNumber].Store(binary.BigEndian.Uint64(frame[1:]))
					acknowledged[clientNumber].Store(number)
					addsSent.Add(1)
					if frame, err := client.call(transactionRequest(nil, []effect{{operation: effectAdd, key: []byte("counter"), amount: 1}})); err != nil || frame[0] != statusOK {
						return
					}
					added.Add(1)
				}
			})
		}
		time.Sleep(time.Duration(100+rand.IntN(300)) * time.Millisecond)
		if err := process.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		process.Wait()
		writing.Wait()
	}
	if total < rounds*clients {
		t.Fatalf("the rounds verified %d puts, which is too few to show the property", total)
	}
}
