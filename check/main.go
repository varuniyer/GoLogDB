// Command check runs, as root on a throwaway Fedora instance, the checks that docs/durability.md describes, among
// others.
package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

func runInOrder(log io.Writer, repository string, env []string, commands ...[]string) error {
	for _, command := range commands {
		if err := run(log, repository, env, command[0], command[1:]...); err != nil {
			return err
		}
	}
	return nil
}

// repositoryName names the copy of the checkout in the work directory.
const repositoryName = "repository"

// The unprivileged checks write these under the work directory, and the power-cut tests read them.
func repositoryIn(work string) string    { return filepath.Join(work, repositoryName) }
func powerCutProgram(work string) string { return filepath.Join(work, "power-cut-tests") }
func storeTest(work string) string       { return filepath.Join(work, "store.test") }
func lazyFSSource(work string) string    { return filepath.Join(work, "lazyfs") }

// unprivilegedFlag starts the process that runs the checks as nobody.
const unprivilegedFlag = "-unprivileged"

func unprivilegedChecks(work string) error {
	repository := repositoryIn(work)
	err := runInOrder(os.Stdout, repository, nil,
		[]string{"go", "get", "-u", "-t", "./..."},
		[]string{"go", "mod", "tidy"},
		[]string{"go", "build", "-o", powerCutProgram(work), "./power-cut-tests"})
	if err != nil {
		return err
	}
	goCheck := func(name string, env []string, arguments ...string) check {
		return check{name, func(log io.Writer) error { return run(log, repository, env, "go", arguments...) }}
	}
	checks := []check{
		{"static_checks", func(log io.Writer) error {
			if err := gofmt(log, repository); err != nil {
				return err
			}
			if err := run(log, repository, nil, "go", "vet", "./..."); err != nil {
				return err
			}
			outside, err := capturedOutput(log, repository, nil, "go", "list", "-deps", "-f", "{{with .Module}}{{if not .Main}}{{$.ImportPath}}{{end}}{{end}}", ".")
			if err != nil {
				return err
			}
			if outside != "" {
				return errors.New("These packages come from outside the standard library: " + outside)
			}
			return run(log, repository, nil, "go", "run", "golang.org/x/vuln/cmd/govulncheck@latest", "./...")
		}},
		goCheck("go test ./...", nil, "test", "-timeout", "40m", "./..."),
		goCheck("go test -race ./...", []string{"CGO_ENABLED=1"}, "test", "-race", "-timeout", "40m", "./..."),
	}
	for _, target := range [][2]string{
		{"FuzzReplay", "./store"}, {"FuzzReplayArbitraryPayloads", "./store"}, {"FuzzMutatedLog", "./store"}, {"FuzzVerify", "./store"},
		{"FuzzBackupMutatedLog", "./store"}, {"FuzzChunk", "./store"}, {"FuzzIndexFile", "./store"}, {"FuzzDecodeRequest", "."},
	} {
		checks = append(checks, goCheck("fuzz "+target[0]+" "+target[1], nil, "test", "-run", "^$", "-fuzz", "^"+target[0]+"$", "-fuzztime", "60s", target[1]))
	}
	return inParallel(append(checks,
		check{"python_client", func(log io.Writer) error {
			environment := work + "/environment"
			err := runInOrder(log, repository, nil,
				[]string{"go", "build", "-o", work + "/gologdb", "."},
				[]string{"go", "run", "./clients/python/fetch-python", work + "/python"},
				[]string{work + "/python/bin/python3", "-m", "venv", environment},
				[]string{environment + "/bin/pip", "install", "--quiet", "./clients/python"})
			if err != nil {
				return err
			}
			err = run(log, repository+"/clients/python", []string{"GOLOGDB_BINARY=" + work + "/gologdb"}, environment+"/bin/python",
				"-m", "unittest", "--verbose", "test_gologdb", "test_read_set", "test_synchronous")
			if err != nil {
				return err
			}
			return runInOrder(log, repository, nil,
				[]string{environment + "/bin/pip", "install", "--quiet", "basedpyright", "ruff"},
				[]string{environment + "/bin/basedpyright", "--warnings", "--pythonpath", environment + "/bin/python", "--project", "clients/python"},
				[]string{environment + "/bin/ruff", "format", "--no-cache", "--check", "clients/python"})
		}},
		check{"cross_builds", func(log io.Writer) error {
			for _, architecture := range architectures {
				if err := run(log, repository, []string{"GOARCH=" + architecture}, "go", "build", "-o", work+"/gologdb-linux-"+architecture, "."); err != nil {
					return err
				}
			}
			return nil
		}},
		goCheck("go test -c ./store", nil, "test", "-c", "-o", storeTest(work), "./store"),
		check{"lazyfs_build",
			// The power-cut tests run as root below, on this LazyFS and the test binary of the store.
			func(log io.Writer) error {
				lazyfs := lazyFSSource(work)
				err := runInOrder(log, repository, nil,
					[]string{"git", "init", "--quiet", lazyfs},
					[]string{"git", "-C", lazyfs, "fetch", "--quiet", "--depth", "1", "https://github.com/dsrhaslab/lazyfs", "3edad01aa936b81fed9bd64e47e725fc5ef6c977"},
					[]string{"git", "-C", lazyfs, "checkout", "--quiet", "FETCH_HEAD"})
				if err != nil {
					return err
				}
				// The toml library that LazyFS fetches asks for a CMake older than CMake 4 accepts without this.
				return runInOrder(log, repository, []string{"CMAKE_POLICY_VERSION_MINIMUM=3.5"},
					[]string{"cmake", "-S", lazyfs + "/libs/libpcache", "-B", lazyfs + "/libs/libpcache/build"},
					[]string{"cmake", "--build", lazyfs + "/libs/libpcache/build"},
					[]string{"cmake", "-DLAZYFS_BUILD_TESTS=OFF", "-S", lazyfs + "/lazyfs", "-B", lazyfs + "/lazyfs/build"},
					[]string{"cmake", "--build", lazyfs + "/lazyfs/build"})
			}}))
}

func powerCutTests(work string) error {
	repository := repositoryIn(work)
	if err := os.Setenv("TMPDIR", filepath.Join(work, temporaryName)); err != nil {
		return err
	}
	var system syscall.Utsname
	if err := syscall.Uname(&system); err != nil {
		return err
	}
	var release []byte
	for _, character := range system.Release {
		if character == 0 {
			break
		}
		release = append(release, byte(character))
	}
	if err := dnfInstall("kernel-modules-core-" + string(release)); err != nil {
		return err
	}
	if err := run(os.Stdout, "", nil, "modprobe", "dm-flakey"); err != nil {
		return err
	}
	// A failed control leaves its file system mounted under work.
	defer func() {
		_ = run(io.Discard, "", nil, "umount", "--lazy", "/mnt/lazyfs")
		mounts, err := os.ReadFile("/proc/mounts")
		var left []string
		for _, line := range strings.Split(string(mounts), "\n") {
			if fields := strings.Fields(line); len(fields) > 1 && strings.HasPrefix(fields[1], work+"/") {
				left = append(left, fields[1])
			}
		}
		if err == nil && len(left) > 0 {
			err = run(os.Stderr, "", nil, "umount", append([]string{"--lazy"}, left...)...)
		}
		if err != nil {
			os.Stderr.WriteString("check: " + err.Error() + "\n")
		}
	}()
	// powerCut runs one power-cut test through the program that the unprivileged checks built.
	powerCut := func(log io.Writer, env []string, test string, flags ...string) error {
		return run(log, repository, env, powerCutProgram(work), append([]string{"run", test, storeTest(work)}, flags...)...)
	}
	// The LazyFS tests share one mount, so they run one after another.
	checks := []check{{"lazyfs_tests", func(log io.Writer) error {
		env := []string{"GOLOGDB_LAZYFS_DIRECTORY=/mnt/lazyfs/store", "GOLOGDB_LAZYFS_FIFO=/run/lazyfs.fifo"}
		if err := run(log, repository, env, powerCutProgram(work), "mount-lazyfs", lazyFSSource(work)+"/lazyfs/build/lazyfs"); err != nil {
			return err
		}
		for _, test := range []string{"TestPowerCutLazyFS", "TestReplicaPowerCutLazyFS", "TestSynchronousPowerCutLazyFS"} {
			if err := powerCut(log, env, test); err != nil {
				return err
			}
		}
		return nil
	}}}
	// flakey adds one dm-flakey test on fileSystem. Each run makes its own image and devices.
	flakey := func(fileSystem, test string, flags ...string) {
		checks = append(checks, check{strings.Join(append([]string{"flakey", fileSystem, test}, flags...), " "), func(log io.Writer) error {
			return powerCut(log, []string{"GOLOGDB_POWERCUT_FILE_SYSTEM=" + fileSystem}, test, flags...)
		}})
	}
	for _, fileSystem := range []string{"ext4", "xfs"} {
		flakey(fileSystem, "TestPowerCutFlakey")
		flakey(fileSystem, "TestPowerCutFlakey", "-powerrecovery")
		flakey(fileSystem, "TestReplicaPowerCutFlakey")
		flakey(fileSystem, "TestSynchronousPowerCutFlakey")
	}
	return inParallel(checks)
}

func main() {
	exitOnFailure(func() error {
		if len(os.Args) == 3 && os.Args[1] == unprivilegedFlag {
			return unprivilegedChecks(os.Args[2])
		}
		err := dnfInstall("git", "diffutils", "findutils", "util-linux", "sudo", "python3", "gcc", "gcc-c++", "cmake", "make", "pkgconf-pkg-config",
			"fuse3", "fuse3-devel", "device-mapper", "e2fsprogs", "xfsprogs", "kmod")
		if err != nil {
			return err
		}
		work, err := workDirectory(map[string]string{repositoryName: "."})
		if work != "" {
			defer os.RemoveAll(work)
		}
		if err != nil {
			return err
		}
		if err := runUnprivileged(work, unprivilegedFlag, work); err != nil {
			return err
		}
		return powerCutTests(work)
	})
}
