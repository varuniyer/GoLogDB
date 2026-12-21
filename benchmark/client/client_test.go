package client

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const adminPassword = "the administrative password"

// startServer runs the server binary that GOLOGDB_BINARY names on a new directory, sets the credential of
// the project "test" through the administrative credential, and returns the server's address.
func startServer(t *testing.T) string {
	t.Helper()
	binary := os.Getenv("GOLOGDB_BINARY")
	if binary == "" {
		t.Skip("GOLOGDB_BINARY names no server binary")
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	// "gologdb hash" reads the password from a terminal alone, which script supplies.
	hash := exec.Command("script", "-qec", binary+" hash > "+filepath.Join(dir, "hash"), "/dev/null")
	hash.Stdin = strings.NewReader(adminPassword + "\n")
	if out, err := hash.CombinedOutput(); err != nil {
		t.Fatalf("hash: %v %s", err, out)
	}
	server := exec.Command(binary, "-data", filepath.Join(dir, "data"), "-admin-password-hash", filepath.Join(dir, "hash"), "-listen", "127.0.0.1:0")
	var log bytes.Buffer
	server.Stderr = &log
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Process.Kill(); server.Wait() })
	var addr string
	for range 100 {
		if _, rest, ok := strings.Cut(log.String(), " on "); ok {
			addr, _, _ = strings.Cut(rest, ".\n")
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if addr == "" {
		t.Fatalf("the server's log names no address: %q", log.String())
	}
	admin, err := Dial(addr, nil, "admin", adminPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.SetCredential("test", "the project's password"); err != nil {
		t.Fatal(err)
	}
	return addr
}

func TestGetPutScanDelete(t *testing.T) {
	c, err := Dial(startServer(t), nil, "test", "the project's password")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, k := range []string{"a/1", "a/2", "a/3", "b/1"} {
		if err := c.Put([]byte(k), []byte("value of "+k)); err != nil {
			t.Fatal(err)
		}
	}
	found, version, value, hasValue, err := c.Get([]byte("a/2"), 0, 0)
	if err != nil || !found || !hasValue || string(value) != "value of a/2" || version == 0 {
		t.Fatalf("Get(a/2) = %v %d %q %v %v", found, version, value, hasValue, err)
	}
	if found, _, _, _, err := c.Get([]byte("missing"), 0, 0); err != nil || found {
		t.Fatalf("Get(missing) = %v %v", found, err)
	}
	if _, _, _, hasValue, err := c.Get([]byte("a/2"), FlagKeysOnly, 0); err != nil || hasValue {
		t.Fatalf("a keys-only Get returned a value: %v %v", hasValue, err)
	}
	var keys []string
	more, last, n, err := c.Scan([]byte("a/"), FlagResume, []byte("a/1"), 1, func(key []byte, _ uint64, value []byte) {
		keys = append(keys, string(key)+"="+string(value))
	})
	if err != nil || !more || n != 1 || string(last) != "a/2" || strings.Join(keys, ",") != "a/2=value of a/2" {
		t.Fatalf("Scan after a/1 = %v %q %d %v %v", more, last, n, keys, err)
	}
	if err := c.Delete([]byte("a/2")); err != nil {
		t.Fatal(err)
	}
	if found, _, _, _, err := c.Get([]byte("a/2"), 0, 0); err != nil || found {
		t.Fatalf("Get(a/2) after Delete = %v %v", found, err)
	}
}
