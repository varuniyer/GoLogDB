// Package testserver starts the server binary that GOLOGDB_BINARY names for the benchmark's tests.
package testserver

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gologdb/benchmark/client"
)

// AdminPassword is the administrative password of the server that Start runs.
const AdminPassword = "the administrative password"

// ProjectPassword is the password of the project "ycsb" that Start creates.
const ProjectPassword = "the project's password"

// Start runs the server binary that GOLOGDB_BINARY names on a new directory, sets the credential of
// the project "ycsb" through the administrative credential, and returns the server's address.
func Start(t *testing.T) string {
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
	hash.Stdin = strings.NewReader(AdminPassword + "\n")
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
	admin, err := client.Dial(addr, nil, "admin", AdminPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.SetCredential("ycsb", ProjectPassword); err != nil {
		t.Fatal(err)
	}
	return addr
}
