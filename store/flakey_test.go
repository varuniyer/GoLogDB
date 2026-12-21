package store

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func runCommand(name string, arguments ...string) (string, error) {
	output, err := exec.Command(name, arguments...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s %s: %w: %s", name, strings.Join(arguments, " "), err, output)
	}
	return strings.TrimSpace(string(output)), nil
}

// TestPowerCutFlakey puts a file system on a loop device under the kernel's dm-flakey target and
// drops every write that only the page cache holds. It needs root, losetup, dmsetup, and mkfs, and
// it runs only when GOLOGDB_POWERCUT_FILE_SYSTEM names ext4 or xfs.
func TestPowerCutFlakey(t *testing.T) {
	flakey(t, func(directory string, cut, restore func() error) {
		powerRounds(t, directory, *powerRoundCount, cut, restore)
	})
}

// TestFollowerPowerCutFlakey runs a follower on that file system, and a writer on a disk that the cut spares.
func TestFollowerPowerCutFlakey(t *testing.T) {
	flakey(t, func(directory string, cut, restore func() error) {
		followerPowerRounds(t, directory, *powerRoundCount, false, cut, restore)
	})
}

// TestSynchronousPowerCutFlakey runs the follower on that file system and a synchronous writer on a disk that the cut spares.
func TestSynchronousPowerCutFlakey(t *testing.T) {
	flakey(t, func(directory string, cut, restore func() error) {
		followerPowerRounds(t, directory, *powerRoundCount, true, cut, restore)
	})
}

// flakey mounts the file system and runs rounds on a directory of it.
func flakey(t *testing.T, rounds func(directory string, cut, restore func() error)) {
	fileSystemType := os.Getenv("GOLOGDB_POWERCUT_FILE_SYSTEM")
	if fileSystemType == "" || os.Geteuid() != 0 {
		t.Skip("this test needs root and GOLOGDB_POWERCUT_FILE_SYSTEM set to ext4 or xfs")
	}
	must := func(name string, arguments ...string) string {
		output, err := runCommand(name, arguments...)
		if err != nil {
			t.Fatal(err)
		}
		return output
	}
	work := t.TempDir()
	image, mount := filepath.Join(work, "disk.img"), filepath.Join(work, "mount")
	if err := os.Mkdir(mount, 0o700); err != nil {
		t.Fatal(err)
	}
	must("truncate", "--size=1G", image)
	must("mkfs."+fileSystemType, "-q", image)
	loop := must("losetup", "--find", "--show", image)
	t.Cleanup(func() { runCommand("losetup", "--detach", loop) })
	sectors := must("blockdev", "--getsz", loop)
	name := fmt.Sprintf("gologdb-flakey-%d", os.Getpid())
	device := "/dev/mapper/" + name
	// This table passes every write for an hour.
	allow := fmt.Sprintf("0 %s flakey %s 0 3600 0", sectors, loop)
	must("dmsetup", "create", name, "--table", allow)
	t.Cleanup(func() {
		for range 10 {
			if _, err := runCommand("dmsetup", "remove", name); err == nil {
				return
			}
			time.Sleep(time.Second)
		}
	})
	reload := func(table string) error {
		if _, err := runCommand("dmsetup", "suspend", "--nolockfs", name); err != nil {
			return err
		}
		_, err := runCommand("dmsetup", "load", name, "--table", table)
		if _, resumeErr := runCommand("dmsetup", "resume", name); err == nil {
			err = resumeErr
		}
		return err
	}
	must("mount", "-t", fileSystemType, device, mount)
	t.Cleanup(func() { runCommand("umount", mount) })
	directory := filepath.Join(mount, "store")
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	must("sync", "--file-system", mount)
	rounds(directory,
		// This table is down for an hour with drop_writes, under which the device reports each write
		// as done and discards it.
		func() error { return reload(fmt.Sprintf("0 %s flakey %s 0 0 3600 1 drop_writes", sectors, loop)) },
		func() error {
			// The unmount writes the page cache out, and the device discards it.
			var err error
			for range 50 {
				if _, err = runCommand("umount", mount); err == nil {
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			if err != nil {
				return err
			}
			if err := reload(allow); err != nil {
				return err
			}
			_, err = runCommand("mount", "-t", fileSystemType, device, mount)
			return err
		})
}
