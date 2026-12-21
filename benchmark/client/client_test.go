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

func TestMultiGetCountTransactionLease(t *testing.T) {
	var counts Counts
	c, err := DialCounting(startServer(t), nil, "test", "the project's password", &counts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, k := range []string{"t/a/1", "t/a/2", "t/b/1", "t/b/2", "t/b/3"} {
		if err := c.Put([]byte(k), []byte("v"+k)); err != nil {
			t.Fatal(err)
		}
	}
	var found []string
	answered, err := c.MultiGet([][]byte{[]byte("t/a/1"), []byte("nothing"), []byte("t/b/3")}, func(i int, _ uint64, value []byte) {
		found = append(found, string(value))
	})
	if err != nil || answered != 3 || strings.Join(found, ",") != "vt/a/1,vt/b/3" {
		t.Fatalf("MultiGet = %d %v %v", answered, found, err)
	}
	if n, err := c.Count([]byte("t/b/")); err != nil || n != 3 {
		t.Fatalf("Count(t/b/) = %d %v", n, err)
	}
	if groups, err := c.CountByDelimiter([]byte("t/"), '/'); err != nil || groups != 2 {
		t.Fatalf("CountByDelimiter(t/) = %d %v", groups, err)
	}
	var reversed []string
	if _, _, _, err := c.Scan([]byte("t/b/"), FlagReverse|FlagKeysOnly, nil, 2, func(key []byte, _ uint64, value []byte) {
		reversed = append(reversed, string(key))
		if value != nil {
			t.Errorf("a keys-only scan returned a value for %s", key)
		}
	}); err != nil || strings.Join(reversed, ",") != "t/b/3,t/b/2" {
		t.Fatalf("reverse scan = %v %v", reversed, err)
	}
	_, version, _, _, err := c.Get([]byte("t/a/1"), FlagKeysOnly, 0)
	if err != nil {
		t.Fatal(err)
	}
	if found, again, _, hasValue, err := c.Get([]byte("t/a/1"), 0, version); err != nil || !found || again != version || hasValue {
		t.Fatalf("Get at the held version = %v %d %v %v", found, again, hasValue, err)
	}
	applied, err := c.Transaction([]Condition{{Key: []byte("t/a/1"), Version: version}},
		[]Effect{{Type: 0, Key: []byte("t/a/1"), Value: []byte("new")}, {Type: 2, Key: []byte("counter"), Amount: 5}})
	if err != nil || !applied {
		t.Fatalf("Transaction at the version = %v %v", applied, err)
	}
	if applied, err := c.Transaction([]Condition{{Key: []byte("t/a/1"), Version: version}}, nil); err != nil || applied {
		t.Fatalf("Transaction at the old version = %v %v", applied, err)
	}
	if _, _, value, _, err := c.Get([]byte("counter"), 0, 0); err != nil || string(value) != "5" {
		t.Fatalf("counter = %q %v", value, err)
	}
	if taken, err := c.Lease([]byte("lease"), []byte("one"), 60000); err != nil || !taken {
		t.Fatalf("first lease = %v %v", taken, err)
	}
	if taken, err := c.Lease([]byte("lease"), []byte("two"), 60000); err != nil || taken {
		t.Fatalf("lease of another owner = %v %v", taken, err)
	}
	if counts.Sent.Load() == 0 || counts.Received.Load() == 0 {
		t.Fatalf("the counts hold %d and %d bytes", counts.Sent.Load(), counts.Received.Load())
	}
}
