// Package testserver starts the server binary that GOLOGDB_BINARY names for the benchmark's tests.
package testserver

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"GoLogDB/client"
)

// AdminPassword is the administrative password of the server that Start runs.
const AdminPassword = "the administrative password"

// ProjectPassword is the password of the project "ycsb" that Start creates.
const ProjectPassword = "the project's password"

// Start runs the server binary that GOLOGDB_BINARY names on a new directory, sets the credential of
// the project "ycsb" through the administrative credential, and returns the server's address.
func Start(t *testing.T) string {
	t.Helper()
	address, _ := start(t, false)
	return address
}

// StartTLS is Start with a certificate for 127.0.0.1, and it also returns the PEM file that holds the certificate.
func StartTLS(t *testing.T) (address, certificateFile string) {
	t.Helper()
	return start(t, true)
}

func start(t *testing.T, useTLS bool) (string, string) {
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
	arguments := []string{"-data-directory", filepath.Join(dir, "data"), "-admin-password-hash", filepath.Join(dir, "hash"), "-listen", "127.0.0.1:0"}
	certificateFile := filepath.Join(dir, "certificate.pem")
	var tlsConfiguration *tls.Config
	if useTLS {
		writeCertificate(t, certificateFile, filepath.Join(dir, "key.pem"))
		arguments = append(arguments, "-certificate", certificateFile, "-key", filepath.Join(dir, "key.pem"))
		var err error
		if tlsConfiguration, err = client.TLSConfiguration(certificateFile); err != nil {
			t.Fatal(err)
		}
	}
	server := exec.Command(binary, arguments...)
	var log bytes.Buffer
	server.Stderr = &log
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Process.Kill(); server.Wait() })
	var address string
	for range 100 {
		if _, rest, ok := strings.Cut(log.String(), " on "); ok {
			address, _, _ = strings.Cut(rest, ".\n")
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if address == "" {
		t.Fatalf("the server's log names no address: %q", log.String())
	}
	admin, err := client.Dialer{TLS: tlsConfiguration}.Dial(address, "admin", AdminPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.SetCredential("ycsb", ProjectPassword); err != nil {
		t.Fatal(err)
	}
	return address, certificateFile
}

func writeCertificate(t *testing.T, certificateFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true,
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	certificateEncoding, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	privateKeyEncoding, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	for file, block := range map[string]*pem.Block{certificateFile: {Type: "CERTIFICATE", Bytes: certificateEncoding}, keyFile: {Type: "PRIVATE KEY", Bytes: privateKeyEncoding}} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
