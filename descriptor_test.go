package main

import (
	"bufio"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// inherit starts the built server with socket as its descriptor 3 and returns the command and its first log
// line, which names the address it serves or the reason it stopped.
func inherit(t *testing.T, built string, socket interface{ File() (*os.File, error) }, arguments ...string) (*exec.Cmd, string) {
	t.Helper()
	file, err := socket.File()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	process := exec.Command(built, append(arguments, "-data-directory", t.TempDir(), "-listen", "fd/3")...)
	process.ExtraFiles = []*os.File{file}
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
	if err != nil {
		t.Fatalf("the server's first log line is %q, %v", line, err)
	}
	return process, line
}

// passwordFlags writes the administrative and replication password hashes and returns the flags that name them.
func passwordFlags(t *testing.T) []string {
	t.Helper()
	var flags []string
	for flag, password := range map[string]string{"-admin-password-hash": adminPassword, "-replication-password-hash": replicationPassword} {
		hash, err := hashPassword(password)
		if err != nil {
			t.Fatal(err)
		}
		name := filepath.Join(t.TempDir(), "hash")
		if err := os.WriteFile(name, []byte(hash), 0o600); err != nil {
			t.Fatal(err)
		}
		flags = append(flags, flag, name)
	}
	return flags
}

// listenUnix returns a Unix socket under a short directory, because a socket's path has a limit of 108 bytes.
func listenUnix(t *testing.T, network string) *net.UnixListener {
	t.Helper()
	directory, err := os.MkdirTemp("", "s")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(directory) })
	listener, err := net.ListenUnix(network, &net.UnixAddr{Name: filepath.Join(directory, "socket"), Net: network})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	return listener
}

func TestTheBinaryServesAnInheritedUnixSocket(t *testing.T) {
	built, directory, flags := buildBinary(t), t.TempDir(), passwordFlags(t)
	_, clientTLS := newCertificate(t, directory)
	for _, encryption := range []bool{false, true} {
		listener := listenUnix(t, "unix")
		path := listener.Addr().String()
		arguments, configuration := flags, clientTLS
		if encryption {
			arguments = append([]string{"-certificate", filepath.Join(directory, "certificate.pem"), "-key", filepath.Join(directory, "key.pem")}, flags...)
		} else {
			configuration = nil
		}
		process, line := inherit(t, built, listener, arguments...)
		if !strings.HasSuffix(line, " on "+path+".\n") {
			t.Fatalf("the server's first log line is %q", line)
		}
		client := newProject(t, path, configuration, "one")
		client.must(t, statusOK, putRequest("k", "v"))
		if value, _, _ := client.get(t, "k"); value != "v" {
			t.Fatalf("k holds %q", value)
		}
		login(t, path, configuration, replicationName, replicationPassword)
		if err := process.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := process.Wait(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("the server removed the parent's socket: %v", err)
		}
	}
}

func TestAUnixPeerLogsInAsALoopbackPeer(t *testing.T) {
	built, flags := buildBinary(t), passwordFlags(t)
	for networks, status := range map[string]byte{"127.0.0.0/8": statusOK, "::1/128": statusOK, "0.0.0.0/0": statusOK, "192.0.2.0/24,2001:db8::/64": statusAuthenticationFailed} {
		listener := listenUnix(t, "unix")
		inherit(t, built, listener, append([]string{"-admin-networks", networks, "-replication-networks", networks}, flags...)...)
		for name, password := range map[string]string{adminName: adminPassword, replicationName: replicationPassword} {
			if reply, err := connect(t, listener.Addr().String(), nil).call(helloFrame(name, password)); err != nil || len(reply) != 1 || reply[0] != status {
				t.Errorf("with the networks %s the login of %s answers %v, %v", networks, name, reply, err)
			}
		}
	}
}

func TestTheBinaryChecksAnInheritedSocket(t *testing.T) {
	built, directory, flags := buildBinary(t), t.TempDir(), passwordFlags(t)
	_, clientTLS := newCertificate(t, directory)
	listen := func(address string) *net.TCPListener {
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { listener.Close() })
		return listener.(*net.TCPListener)
	}
	loopback := listen("127.0.0.1:0")
	inherit(t, built, loopback, flags...)
	login(t, loopback.Addr().String(), nil, adminName, adminPassword)
	_, line := inherit(t, built, listen("0.0.0.0:0"), flags...)
	if !strings.Contains(line, "loopback") {
		t.Errorf("the server without a certificate on every address printed %q", line)
	}
	_, line = inherit(t, built, listen("0.0.0.0:0"), append([]string{"-certificate", filepath.Join(directory, "certificate.pem"), "-key", filepath.Join(directory, "key.pem")}, flags...)...)
	_, port, _ := net.SplitHostPort(strings.TrimSuffix(line[strings.LastIndex(line, " on ")+4:], ".\n"))
	login(t, "127.0.0.1:"+port, clientTLS, adminName, adminPassword)
	if _, line := inherit(t, built, listenUnix(t, "unixpacket"), flags...); !strings.Contains(line, "stream socket") {
		t.Errorf("the server on a sequenced-packet socket printed %q", line)
	}
	// Descriptor 0 is the null device here, and the other values name no socket.
	for _, spec := range []string{"fd/0", "fd/99", "fd/-1", "fd/", "fd/three"} {
		refused, err := exec.Command(built, append([]string{"-data-directory", directory, "-listen", spec}, flags...)...).CombinedOutput()
		if err == nil {
			t.Errorf("the server on %s printed %q", spec, refused)
		}
	}
}
