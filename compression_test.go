package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"gologdb/store"
)

// compressingStore opens a store in a new directory whose commits compress values of 256 bytes and more, and returns it with the directory.
func compressingStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	directory := t.TempDir()
	opened, err := store.Open(directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { opened.Close() })
	if err := opened.SetCompression(256, 5); err != nil {
		t.Fatal(err)
	}
	return opened, directory
}

func TestTheServerReturnsCompressedValuesWhole(t *testing.T) {
	opened, directory := compressingStore(t)
	_, address := serveStore(t, opened, nil, keepLimits)
	c := newProject(t, address, nil, "one")
	values := map[string]string{}
	for _, size := range []int{0, 1, 255, 256, 257, 5000, 600000} {
		key := fmt.Sprint("k", size)
		values[key] = strings.Repeat("compressible text ", size/18+1)[:size]
		c.must(t, statusOK, putRequest(key, values[key]))
	}
	for key, value := range values {
		if got, _, found := c.get(t, key); !found || got != value {
			t.Errorf("a get of %s returned %d bytes, found %v", key, len(got), found)
		}
	}
	listed := c.scan(t, "k", 0, "", everything)
	if len(listed.keys) != len(values) {
		t.Fatalf("a scan lists %d keys", len(listed.keys))
	}
	for i, key := range listed.keys {
		if listed.values[i] != values[key] {
			t.Errorf("a scan returned %d bytes for %s", len(listed.values[i]), key)
		}
	}
	c.must(t, statusOK, transactionRequest([]condition{{key: []byte("k5000"), onValue: true, value: []byte(values["k5000"])}}, []effect{{operation: effectPut, key: []byte("flag"), value: []byte("held")}}))
	if value, _, _ := c.get(t, "flag"); value != "held" {
		t.Errorf("a value condition on a compressed key did not hold, and flag reads %q", value)
	}
	if info, err := os.Stat(filepath.Join(directory, "00000000.log")); err != nil || info.Size() > 20000 {
		t.Errorf("the log holds %v bytes for about 600,000 bytes of compressible values, %v", info.Size(), err)
	}
}

func TestTheServerCapsTheBytesOfAReplyWithCompressedValues(t *testing.T) {
	opened, directory := compressingStore(t)
	_, address := serveStore(t, opened, nil, keepLimits)
	capReplyBytes(t, address)
	if info, err := os.Stat(filepath.Join(directory, "00000000.log")); err != nil || info.Size() > 1<<20 {
		t.Errorf("the log holds %v bytes for 20 MiB of values, %v", info.Size(), err)
	}
}

func TestTheBinaryTakesTheCompressionFlags(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	hash, err := hashPassword(adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	hashFile := filepath.Join(directory, "hash")
	if err := os.WriteFile(hashFile, []byte(hash), 0o600); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(directory, "data")
	process, address := runBinary(t, built, "-data", data, "-admin-password-hash", hashFile, "-compress-minimum-bytes", "100", "-compression-level", "9")
	login(t, address, nil, adminName, adminPassword).must(t, statusOK, setCredentialRequest("one", "one password"))
	c := login(t, address, nil, "one", "one password")
	value := strings.Repeat("0123456789", 20000)
	c.must(t, statusOK, putRequest("big", value))
	c.must(t, statusOK, putRequest("small", strings.Repeat("a", 99)))
	if got, _, _ := c.get(t, "big"); got != value {
		t.Errorf("the server returned %d bytes for a value of %d", len(got), len(value))
	}
	process.Process.Kill()
	process.Wait()
	log, err := os.ReadFile(filepath.Join(data, "00000000.log"))
	if err != nil || len(log) > 5000 || !bytes.Contains(log, []byte(strings.Repeat("a", 99))) {
		t.Errorf("the log holds %d bytes, which should be small, with the 99-byte value raw, %v", len(log), err)
	}
	if err := os.Mkdir(filepath.Join(directory, "refused"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, flags := range [][]string{{"-compression-level", "0"}, {"-compression-level", "10"}, {"-compress-minimum-bytes", "-1"}} {
		refused, err := exec.Command(built, append([]string{"-data", filepath.Join(directory, "refused"), "-admin-password-hash", hashFile}, flags...)...).CombinedOutput()
		if err == nil || !strings.Contains(string(refused), "compression takes") {
			t.Errorf("the server with %v ended with %v and printed %q", flags, err, refused)
		}
	}
}
