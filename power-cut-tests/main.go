// Command power-cut-tests runs, as root, the store's power-cut tests on real file systems. "run <test> <test binary> [flags]"
// runs a test of the store's test binary and its controls, and "mount-lazyfs <lazyfs binary>" mounts the LazyFS they share.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"syscall"
	"time"
)

// runTest runs one test of binary as root with the variables and flags, prints its output, and returns it with
// whether the test binary succeeded.
func runTest(test, binary string, variables []string, flags ...string) ([]byte, error) {
	command := exec.Command("sudo", append(append(append([]string{"--preserve-env"}, variables...),
		binary, "-test.run", "^"+test+"$", "-test.v", "-test.timeout", "30m"), flags...)...)
	var output bytes.Buffer
	combined := io.MultiWriter(os.Stdout, &output)
	command.Stdout, command.Stderr = combined, combined
	err := command.Run()
	return output.Bytes(), err
}

// powerCut runs one power-cut test, which must pass without a skip. The controls that follow must each fail on a lost
// commit, a lost backup, a lost replica commit, or a commit that a synchronous writer acknowledged before the replica
// held it, as their patterns require.
func powerCut(test, binary string, flags []string) error {
	output, err := runTest(test, binary, nil, flags...)
	if err != nil {
		return err
	}
	if !regexp.MustCompile("(?m)^--- PASS: " + regexp.QuoteMeta(test)).Match(output) {
		return errors.New(test + " failed or was skipped")
	}
	control := func(variable, message, pattern string) error {
		output, err := runTest(test, binary, []string{variable + "=1"})
		if err == nil {
			return errors.New(message)
		}
		if !regexp.MustCompile(pattern).Match(output) {
			return fmt.Errorf("the failure with %s lacks a match of %s", variable, pattern)
		}
		return nil
	}
	const replicaSync = "GOLOGDB_REPLICA_SYNC_DOES_NOTHING"
	lostReplicaCommit := `the replica printed [0-9]+ and holds|the replica fails to open`
	if strings.HasPrefix(test, "TestSynchronous") {
		if err := control(replicaSync, "The first control passed, so the test cannot see a lost replica commit.", lostReplicaCommit); err != nil {
			return err
		}
		return control("GOLOGDB_ACKNOWLEDGE_BEFORE_REPLICA",
			"The second control passed, so the test cannot see a commit that the writer acknowledged before the replica held it.", lostReplicaCommit)
	}
	if strings.HasPrefix(test, "TestReplica") {
		return control(replicaSync, "The control passed, so the test cannot see a lost replica commit.", lostReplicaCommit)
	}
	err = control("GOLOGDB_WRITER_SYNC_DOES_NOTHING", "The control passed, so the test cannot see a lost commit.",
		`the writer printed [0-9]+ and the store holds|the open after [0-9]+ acknowledged commits failed|contents differ|The writer's (open|read) failed|the printed backup`)
	// xfs writes a file to disk when it closes after a truncate, which a backup does, so only the other file systems lose it.
	if err != nil || os.Getenv("GOLOGDB_POWERCUT_FILE_SYSTEM") == "xfs" {
		return err
	}
	return control("GOLOGDB_BACKUP_SYNC_DOES_NOTHING", "The second control passed, so the test cannot see a lost backup.", "the printed backup")
}

const mountPoint = "/mnt/lazyfs"

// LazyFS keeps running after this program ends.
func mountLazyFS(lazyfs string) error {
	const backing, configuration = "/var/lib/lazyfs", "/run/lazyfs.toml"
	for _, directory := range []string{mountPoint, backing} {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			return err
		}
	}
	if err := os.WriteFile(configuration, []byte(`[faults]
fifo_path="/run/lazyfs.fifo"
[cache]
apply_eviction=false
[cache.simple]
custom_size="1gb"
blocks_per_page=1
[filesystem]
log_all_operations=false
logfile=""
`), 0o644); err != nil {
		return err
	}
	log, err := os.Create("/run/lazyfs.log")
	if err != nil {
		return err
	}
	defer log.Close()
	command := exec.Command(lazyfs, mountPoint, "--config-path", configuration, "-o", "allow_other", "-o", "modules=subdir",
		"-o", "subdir="+backing, "-f")
	command.Stdout, command.Stderr = log, log
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := command.Start(); err != nil {
		return err
	}
	for range 20 {
		if exec.Command("mountpoint", "--quiet", mountPoint).Run() == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	content, err := os.ReadFile(log.Name())
	os.Stderr.Write(content)
	return errors.Join(errors.New("LazyFS failed to mount "+mountPoint), err)
}

func main() {
	err := errors.New("usage: go run ./power-cut-tests run <test> <test binary> [flags] | mount-lazyfs <lazyfs binary>")
	switch {
	case len(os.Args) >= 4 && os.Args[1] == "run":
		err = powerCut(os.Args[2], os.Args[3], os.Args[4:])
	case len(os.Args) == 3 && os.Args[1] == "mount-lazyfs":
		err = mountLazyFS(os.Args[2])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "power-cut-tests:", err)
		os.Exit(1)
	}
}
