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
	client := newProject(t, address, nil, "one")
	values := map[string]string{}
	for _, size := range []int{0, 1, 255, 256, 257, 5000, 600000} {
		key := fmt.Sprint("k", size)
		values[key] = strings.Repeat("compressible text ", size/18+1)[:size]
		client.must(t, statusOK, putRequest(key, values[key]))
	}
	for key, value := range values {
		if got, _, found := client.get(t, key); !found || got != value {
			t.Errorf("a get of %s returned %d bytes, found %v", key, len(got), found)
		}
	}
	listed := client.scan(t, "k", 0, "", everything)
	if len(listed.keys) != len(values) {
		t.Fatalf("a scan lists %d keys", len(listed.keys))
	}
	for i, key := range listed.keys {
		if listed.values[i] != values[key] {
			t.Errorf("a scan returned %d bytes for %s", len(listed.values[i]), key)
		}
	}
	client.must(t, statusOK, transactionRequest([]condition{{key: []byte("k5000"), onValue: true, value: []byte(values["k5000"])}}, []effect{{operation: effectPut, key: []byte("flag"), value: []byte("held")}}))
	if value, _, _ := client.get(t, "flag"); value != "held" {
		t.Errorf("a value condition on a compressed key did not hold, and flag reads %q", value)
	}
	if fileInformation, err := os.Stat(filepath.Join(directory, "00000000.log")); err != nil || fileInformation.Size() > 20000 {
		t.Errorf("the log holds %v bytes for about 600,000 bytes of compressible values, %v", fileInformation.Size(), err)
	}
}

func TestTheServerCapsTheBytesOfAReplyWithCompressedValues(t *testing.T) {
	opened, directory := compressingStore(t)
	_, address := serveStore(t, opened, nil, keepLimits)
	capReplyBytes(t, address)
	if fileInformation, err := os.Stat(filepath.Join(directory, "00000000.log")); err != nil || fileInformation.Size() > 1<<20 {
		t.Errorf("the log holds %v bytes for 20 MiB of values, %v", fileInformation.Size(), err)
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
	process, address := runBinary(t, built, "-data-directory", data, "-admin-password-hash", hashFile, "-compress-minimum-bytes", "100", "-compression-level", "9")
	login(t, address, nil, adminName, adminPassword).must(t, statusOK, setCredentialRequest("one", "one password"))
	client := login(t, address, nil, "one", "one password")
	value := strings.Repeat("0123456789", 20000)
	client.must(t, statusOK, putRequest("big", value))
	client.must(t, statusOK, putRequest("small", strings.Repeat("a", 99)))
	if got, _, _ := client.get(t, "big"); got != value {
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
		refused, err := exec.Command(built, append([]string{"-data-directory", filepath.Join(directory, "refused"), "-admin-password-hash", hashFile}, flags...)...).CombinedOutput()
		if err == nil || !strings.Contains(string(refused), "compression takes") {
			t.Errorf("the server with %v ended with %v and printed %q", flags, err, refused)
		}
	}
}

// jsonLikeRecord returns a JSON-like record whose fields repeat the layout of every other record.
func jsonLikeRecord(i int) string {
	return strings.Repeat(fmt.Sprintf(`{"id":%d,"status":"active","labels":["alpha","beta","gamma"],"note":"measurement %d finished"},`, i, i), 6)
}

func TestTheAdministrativeCredentialSetsTheCompressionDictionary(t *testing.T) {
	var sizes [2]int64
	for round := range 2 {
		opened, directory := compressingStore(t)
		_, address := serveStore(t, opened, nil, keepLimits)
		admin := login(t, address, nil, adminName, adminPassword)
		admin.must(t, statusOK, setCredentialRequest("one", "one password"))
		if round == 1 {
			admin.must(t, statusOK, setCompressionDictionaryRequest(1, []byte(jsonLikeRecord(0)+jsonLikeRecord(1))))
		}
		client := login(t, address, nil, "one", "one password")
		for i := range 200 {
			client.must(t, statusOK, putRequest(fmt.Sprint("k", i), jsonLikeRecord(i+10)))
		}
		for _, i := range []int{0, 99, 199} {
			if value, _, _ := client.get(t, fmt.Sprint("k", i)); value != jsonLikeRecord(i+10) {
				t.Errorf("round %d: k%d reads back as %d bytes", round, i, len(value))
			}
		}
		fileInformation, err := os.Stat(filepath.Join(directory, "00000000.log"))
		if err != nil {
			t.Fatal(err)
		}
		sizes[round] = fileInformation.Size()
	}
	if sizes[1] >= sizes[0] {
		t.Errorf("the log holds %d bytes without the dictionary and %d bytes with it", sizes[0], sizes[1])
	}
}

func TestOnlyTheAdministrativeCredentialMaySetADictionary(t *testing.T) {
	opened, _ := compressingStore(t)
	_, address := serveStore(t, opened, nil, keepLimits)
	admin := login(t, address, nil, adminName, adminPassword)
	admin.must(t, statusOK, setCredentialRequest("one", "one password"))
	login(t, address, nil, "one", "one password").must(t, statusForbidden, setCompressionDictionaryRequest(1, []byte("text")))
	admin.must(t, statusInvalid, setCompressionDictionaryRequest(0, []byte("text")))
	admin.must(t, statusInvalid, setCompressionDictionaryRequest(1, nil))
	admin.must(t, statusInvalid, setCompressionDictionaryRequest(1, make([]byte, 32<<10+1)))
	admin.must(t, statusOK, setCompressionDictionaryRequest(3, []byte("text")))
	admin.must(t, statusInvalid, setCompressionDictionaryRequest(3, []byte("text")))
	admin.must(t, statusInvalid, setCompressionDictionaryRequest(2, []byte("text")))
	admin.must(t, statusOK, setCompressionDictionaryRequest(4, make([]byte, 32<<10)))
	for _, name := range []string{"", "text"} {
		if page := login(t, address, nil, "one", "one password").scan(t, name, 0, "", everything); len(page.keys) != 0 {
			t.Errorf("a project's scan of %q lists %d keys after a dictionary was set", name, len(page.keys))
		}
	}
}
