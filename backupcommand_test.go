package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"GoLogDB/store"
)

var summaryLine = regexp.MustCompile(`^sequence (\d+), (\d+) keys, (\d+) bytes, sha256 ([0-9a-f]{64})\n$`)

// run runs the binary and returns its standard output, its standard error, and its exit status.
func run(t *testing.T, built string, arguments ...string) (printed, logged string, status int) {
	t.Helper()
	var out, standardError bytes.Buffer
	command := exec.Command(built, arguments...)
	command.Stdout, command.Stderr = &out, &standardError
	err := command.Run()
	if exit, isExit := err.(*exec.ExitError); isExit {
		return out.String(), standardError.String(), exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return out.String(), standardError.String(), 0
}

// TestBackupCommandBesideAWritingServer runs gologdb backup while eight clients write to a server, past a checkpoint. Each backup must print the line that gologdb verify prints for it, hold a SHA-256 that matches its
// files, and open under a second server that holds every put whose version the backup's sequence covers.
func TestBackupCommandBesideAWritingServer(t *testing.T) {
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
	// The values' size makes checkpoints due between the backups only while the server stores them raw.
	_, address := runBinary(t, built, "-data-directory", data, "-admin-password-hash", hashFile, "-compress-minimum-bytes", "1000000", "-checkpoint-bytes", "4194304")
	login(t, address, nil, adminName, adminPassword).must(t, statusOK, setCredentialRequest("one", "one password"))
	const clients, interval = 8, 700
	type put struct{ number, version uint64 }
	var mutex sync.Mutex
	var acknowledged [clients][]put
	var count, highest atomic.Uint64
	var stop atomic.Bool
	var writing sync.WaitGroup
	padding := strings.Repeat("x", 32<<10)
	for clientNumber := range clients {
		client := login(t, address, nil, "one", "one password")
		writing.Go(func() {
			for number := uint64(1); !stop.Load(); number++ {
				reply, err := client.call(putRequest(fmt.Sprint("client", clientNumber), fmt.Sprintf("%012d", number)+padding))
				if err != nil || len(reply) != 9 || reply[0] != statusOK {
					t.Errorf("a put of client %d answered %q, %v", clientNumber, reply, err)
					return
				}
				version := uint64(0)
				for _, replyByte := range reply[1:] {
					version = version<<8 | uint64(replyByte)
				}
				mutex.Lock()
				acknowledged[clientNumber] = append(acknowledged[clientNumber], put{number, version})
				mutex.Unlock()
				for seen := highest.Load(); version > seen && !highest.CompareAndSwap(seen, version); seen = highest.Load() {
				}
				count.Add(1)
			}
		})
	}
	defer func() {
		stop.Store(true)
		writing.Wait()
	}()
	segments := map[string]bool{}
	for round := uint64(1); round <= 7; round++ {
		for count.Load() < round*interval {
			time.Sleep(10 * time.Millisecond)
		}
		before, to := highest.Load(), filepath.Join(directory, fmt.Sprint("backup", round))
		if err := os.Mkdir(to, 0o700); err != nil {
			t.Fatal(err)
		}
		printed, logged, status := run(t, built, "backup", "-data-directory", data, "-to", to)
		fields := summaryLine.FindStringSubmatch(printed)
		if status != 0 || logged != "" || fields == nil {
			t.Fatalf("backup %d exited with %d, printed %q, and logged %q", round, status, printed, logged)
		}
		if verified, logged, status := run(t, built, "verify", to); verified != printed || status != 0 || logged != "" {
			t.Fatalf("verify printed %q, logged %q, and exited with %d after backup printed %q", verified, logged, status, printed)
		}
		sequence, _ := strconv.ParseUint(fields[1], 10, 64)
		// The files' bytes are the tree's, then the value files', then the segments', in order.
		names, err := filepath.Glob(filepath.Join(to, "*.log"))
		if err != nil || len(names) == 0 {
			t.Fatalf("backup %d holds no segment, %v", round, err)
		}
		segments[filepath.Base(names[0])] = true
		values, err := filepath.Glob(filepath.Join(to, "*.val"))
		if err != nil {
			t.Fatal(err)
		}
		var joined []byte
		for _, name := range slices.Concat([]string{filepath.Join(to, "data.btree")}, values, names) {
			held, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			if fileInformation, err := os.Stat(name); err != nil || fileInformation.Mode().Perm() != 0o600 {
				t.Fatalf("a file of backup %d has the mode %v, %v", round, fileInformation.Mode(), err)
			}
			joined = append(joined, held...)
		}
		if fmt.Sprintf("%x", sha256.Sum256(joined)) != fields[4] || fields[3] != fmt.Sprint(len(joined)) {
			t.Fatalf("the files of backup %d hold %d bytes, and the line says %q", round, len(joined), printed)
		}
		if sequence < before {
			t.Fatalf("backup %d holds sequence %d and a client had an acknowledgement of version %d before it started", round, sequence, before)
		}
		// A second server on a copy holds the puts that the backup's sequence covers.
		restored := filepath.Join(directory, fmt.Sprint("restored", round))
		if err := os.CopyFS(restored, os.DirFS(to)); err != nil {
			t.Fatal(err)
		}
		second, secondAddress := runBinary(t, built, "-data-directory", restored, "-admin-password-hash", hashFile)
		check := login(t, secondAddress, nil, "one", "one password")
		mutex.Lock()
		for clientNumber := range clients {
			value, version, found := check.get(t, fmt.Sprint("client", clientNumber))
			number, _ := strconv.ParseUint(value[:min(12, len(value))], 10, 64)
			covered := uint64(0)
			for _, pendingPut := range acknowledged[clientNumber] {
				if pendingPut.version <= sequence {
					covered = pendingPut.number
				}
			}
			if !found || version > sequence || number < covered {
				t.Fatalf("backup %d at sequence %d holds put %d of client %d at version %d, found %v, and the client's acknowledged put %d is covered", round, sequence, number, clientNumber, version, found, covered)
			}
		}
		mutex.Unlock()
		second.Process.Kill()
		second.Wait()
		os.RemoveAll(to)
		os.RemoveAll(restored)
	}
	if len(segments) < 2 {
		t.Fatalf("the backups took one segment, %v, so no checkpoint ran between two of them", segments)
	}
}

// TestBackupAndVerifyCommandsRefuse gives the commands a store that stays open in the test, a directory that holds
// a file, a missing directory, a damaged backup, and a wrong command line. Each refusal prints nothing to standard
// output, logs one line, and exits with 1 for a failure and 2 for a wrong command line.
func TestBackupAndVerifyCommandsRefuse(t *testing.T) {
	built, directory := buildBinary(t), t.TempDir()
	data := filepath.Join(directory, "data")
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	opened, err := store.Open(data)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	for i := range 3 {
		if err := opened.Update(func(transaction *store.Transaction) error {
			transaction.Put([]byte(fmt.Sprint("k", i)), []byte("value"))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	first, second := filepath.Join(directory, "first"), filepath.Join(directory, "second")
	for _, to := range []string{first, second} {
		if err := os.Mkdir(to, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	printed, logged, status := run(t, built, "backup", "-data-directory", data, "-to", first)
	if fields := summaryLine.FindStringSubmatch(printed); status != 0 || logged != "" || fields == nil || fields[1] != "3" || fields[2] != "3" {
		t.Fatalf("a backup of a store that stays open exited with %d, printed %q, and logged %q", status, printed, logged)
	}
	whole, err := os.ReadFile(filepath.Join(first, "00000000.log"))
	if err != nil {
		t.Fatal(err)
	}
	damaged := filepath.Join(directory, "damaged")
	truncated := filepath.Join(directory, "truncated")
	for to, content := range map[string][]byte{damaged: append([]byte{whole[0] ^ 1}, whole[1:]...), truncated: whole[:len(whole)-1]} {
		if err := os.CopyFS(to, os.DirFS(first)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, "00000000.log"), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, test := range map[string]struct {
		arguments []string
		status    int
	}{
		"a backup into a directory that holds a file": {[]string{"backup", "-data-directory", data, "-to", first}, 1},
		"a backup into a missing directory":           {[]string{"backup", "-data-directory", data, "-to", filepath.Join(directory, "missing")}, 1},
		"a backup of a missing directory":             {[]string{"backup", "-data-directory", filepath.Join(directory, "missing"), "-to", second}, 1},
		"a verify of a damaged backup":                {[]string{"verify", damaged}, 1},
		"a verify of a truncated backup":              {[]string{"verify", truncated}, 1},
		"a verify of an empty directory":              {[]string{"verify", second}, 1},
		"a backup without -to":                        {[]string{"backup", "-data-directory", data}, 2},
		"a backup with an argument":                   {[]string{"backup", "-data-directory", data, "-to", second, "more"}, 2},
		"a verify of two directories":                 {[]string{"verify", first, second}, 2},
		"a verify without a directory":                {[]string{"verify"}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			printed, logged, status := run(t, built, test.arguments...)
			if status != test.status || printed != "" || logged == "" || (test.status == 1 && strings.Count(logged, "\n") != 1) {
				t.Fatalf("exit %d, printed %q, logged %q", status, printed, logged)
			}
		})
	}
	if left, err := os.ReadDir(second); err != nil || len(left) != 0 {
		t.Fatalf("the refused commands left %v in an empty directory, %v", left, err)
	}
}
