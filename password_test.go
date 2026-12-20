package main

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"log"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	// Under these arguments the process is a shell with job control: it runs the hash command in a foreground
	// process group of its own and writes the command's process number and each stop's signal to its file 3.
	if len(os.Args) == 3 && os.Args[1] == "job-control-shell" {
		hashing, err := syscall.ForkExec(os.Args[2], []string{os.Args[2], "hash"}, &syscall.ProcAttr{Files: []uintptr{0, 1, 2}, Sys: &syscall.SysProcAttr{Foreground: true}})
		if err != nil {
			log.Fatal(err)
		}
		stops := os.NewFile(3, "stops")
		fmt.Fprintln(stops, hashing)
		for {
			var status syscall.WaitStatus
			if _, err := syscall.Wait4(hashing, &status, syscall.WUNTRACED, nil); err != nil {
				log.Fatal(err)
			}
			if !status.Stopped() {
				os.Exit(status.ExitStatus())
			}
			fmt.Fprintln(stops, int(status.StopSignal()))
		}
	}
	// The tests hash many passwords, and a hash carries its own count for the checks.
	hashIterations = 20000
	os.Exit(m.Run())
}

// TestPasswordCheckAcceptsRFC7914sVector checks a hash that holds the key of RFC 7914's section 11
// for PBKDF2-HMAC-SHA-256 with the password "passwd", the salt "salt", and 1 iteration.
func TestPasswordCheckAcceptsRFC7914sVector(t *testing.T) {
	key := []byte{0x55, 0xac, 0x04, 0x6e, 0x56, 0xe3, 0x08, 0x9f, 0xec, 0x16, 0x91, 0xc2, 0x25, 0x44, 0xb6, 0x05,
		0xf9, 0x41, 0x85, 0x21, 0x6d, 0xde, 0x04, 0x65, 0xe6, 0x8b, 0x9d, 0x57, 0xc2, 0x0d, 0xac, 0xbc}
	encode := base64.RawStdEncoding.EncodeToString
	check, err := readPasswordHash("pbkdf2-sha256$1$" + encode([]byte("salt")) + "$" + encode(key[:sha256.Size]))
	if err != nil {
		t.Fatal(err)
	}
	for password, expected := range map[string]bool{"passwd": true, "passwe": false, "": false, "passwd ": false} {
		for range 2 {
			if check.accepts(password) != expected {
				t.Errorf("the password %q is accepted as %v", password, !expected)
			}
		}
	}
}

func TestHashPasswordPrintsAHashThatItsCheckAccepts(t *testing.T) {
	defer func(lowered int) { hashIterations = lowered }(hashIterations)
	hashIterations = 300_000
	first, err := hashPassword("a password")
	if err != nil {
		t.Fatal(err)
	}
	second, err := hashPassword("a password")
	if err != nil {
		t.Fatal(err)
	}
	if first == second || !strings.HasPrefix(first, "pbkdf2-sha256$300000$") {
		t.Fatalf("two hashes of one password are %q and %q", first, second)
	}
	check, err := readPasswordHash(first)
	if err != nil {
		t.Fatal(err)
	}
	timed := func(password string, expected bool) time.Duration {
		start := time.Now()
		if check.accepts(password) != expected {
			t.Errorf("the password %q is accepted as %v", password, !expected)
		}
		return time.Since(start)
	}
	derived := timed("a password", true)
	if repeated := timed("a password", true); repeated > derived/20 {
		t.Errorf("the verified password took %v at first and %v again", derived, repeated)
	}
	if wrong := timed("another password", false); wrong < derived/3 {
		t.Errorf("a wrong password took %v, and the key derivation took %v", wrong, derived)
	}
	if wrong := timed("another password", false); wrong < derived/3 {
		t.Errorf("a wrong password took %v again, and the key derivation took %v", wrong, derived)
	}
	timed("a password", true)
	for _, malformed := range []string{"", "a password", "pbkdf2-sha256$1$c2FsdA", "pbkdf2-sha1$1$c2FsdA$c2FsdA", "pbkdf2-sha256$x$c2FsdA$c2FsdA",
		"pbkdf2-sha256$1$c2FsdA=$c2FsdA", "pbkdf2-sha256$1$c2FsdA$*", first + "$"} {
		if _, err := readPasswordHash(malformed); err == nil {
			t.Errorf("the hash %q is accepted", malformed)
		}
	}
}
