package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const bootLog = "/var/log/bench-boot.log"

// verified downloads a URL to path and fails unless the file has the SHA-256.
func verified(url, path, sum string) error {
	response, err := http.Get(url)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", url, response.Status)
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(io.MultiWriter(file, hash), response.Body); err != nil {
		return err
	}
	if got := hex.EncodeToString(hash.Sum(nil)); got != sum {
		return fmt.Errorf("%s has SHA-256 %s, not %s", path, got, sum)
	}
	fmt.Println("The file " + path + " matches its SHA-256.")
	return file.Close()
}

// hashAtTerminal writes what "gologdb hash" prints for password to path. The command reads the password from a
// terminal alone, which script supplies.
func hashAtTerminal(password, path string) error {
	process := exec.Command("script", "-qec", bench+"/bin/gologdb hash > "+path, "/dev/null")
	process.Stdin, process.Stderr = strings.NewReader(password+"\n"), os.Stderr
	return named(process, process.Run())
}

// prepareInstance installs what an instance of the benchmark needs and builds its programs from the clone of this
// repository that user data made: benchmark prepare-instance loadgen, or
// benchmark prepare-instance server LOADGEN_IP NAME TAG PLAN STORE [REPLICA_IP].
func prepareInstance(arguments []string) {
	requireArguments(arguments, 1)
	role := arguments[0]
	// The instance's later programs inherit these.
	for name, value := range map[string]string{"STORE_VOLUME": storeVolume, "TTY": terminal} {
		if err := os.Setenv(name, value); err != nil {
			fail(err)
		}
	}
	note := func(message string) { writeLine(terminal, os.O_TRUNC, "YB "+role+" "+message) }
	// check ends the preparation at a failure and writes the end of the log to the console.
	check := func(err error) {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			text, _ := os.ReadFile(bootLog)
			note("The preparation failed, and the log ends: " + strings.ReplaceAll(string(text[max(0, len(text)-300):]), "\n", " "))
			os.Exit(1)
		}
	}
	log, err := os.OpenFile(bootLog, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	check(err)
	// The programs that this one runs write their output to the log.
	check(syscall.Dup3(int(log.Fd()), 1, 0))
	check(syscall.Dup3(int(log.Fd()), 2, 0))
	arguments = arguments[1:]
	// A server that lacks arguments fails before anything is installed.
	if role == "server" && len(arguments) < 5 {
		check(fmt.Errorf("The server role takes the arguments LOADGEN_IP NAME TAG PLAN STORE [REPLICA_IP]."))
	}
	must := func(name string, arguments ...string) { check(run(name, arguments...)) }
	read := func(name string, arguments ...string) string {
		text, err := output(name, arguments...)
		check(err)
		return text
	}
	runIn := func(directory, name string, arguments ...string) {
		process := command(name, arguments...)
		process.Dir = directory
		check(process.Run())
	}

	address, _, _ := strings.Cut(at(strings.Fields(read("ip", "-4", "-o", "addr", "show", "scope", "global")), 3), "/")
	for _, directory := range []string{"bin", "pub", "out", "run"} {
		check(os.MkdirAll(bench+"/"+directory, 0o755))
	}
	check(os.MkdirAll(storeVolume, 0o755))
	for _, file := range []string{"memory-endpoint.go.txt", "memory-difference.py"} {
		must("cp", repositoryPath+"/benchmark/scripts/"+file, bench+"/")
	}
	note("The instance began booting.")
	if role == "server" {
		// The root file system keeps the image's size, and the rest of the volume becomes ext4 for the stores.
		// findmnt names a btrfs subvolume after the device in brackets, which lsblk does not take.
		disk := "/dev/" + read("lsblk", "-no", "PKNAME", strings.SplitN(read("findmnt", "-no", "SOURCE", "/"), "[", 2)[0])
		partition := command("sfdisk", "--append", "--no-reread", "--force", disk)
		partition.Stdin = strings.NewReader(",,L\n")
		check(partition.Run())
		if run("partx", "-u", disk) != nil {
			must("partprobe", disk)
		}
		must("udevadm", "settle")
		var last string
		for last = range strings.SplitSeq(read("lsblk", "-lnpo", "NAME", disk), "\n") {
		}
		size, err := strconv.ParseInt(strings.TrimSpace(read("lsblk", "-bno", "SIZE", last)), 10, 64)
		check(err)
		if size <= 20000000000 {
			check(fmt.Errorf("%s holds %d bytes, which is too few for the stores", last, size))
		}
		must("mkfs.ext4", "-q", "-F", "-E", "lazy_itable_init=0,lazy_journal_init=0", last)
		must("mount", last, storeVolume)
		note("The data file system is " + strings.Join(strings.Fields(read("findmnt", "-no", "SOURCE,FSTYPE,SIZE,OPTIONS", storeVolume)), " "))
	}
	packages := []string{"git-core", "tar", "gzip", "procps-ng", "python3", "iproute", "curl", "util-linux"}
	if role == "server" {
		packages = append(packages, "gcc", "make", "pkgconf-pkg-config", "openssl-devel", "strace", "nftables", "openssl", "e2fsprogs", "util-linux-script")
	}
	must("dnf", append([]string{"-y", "-q", "install"}, packages...)...)
	note("The packages are installed.")

	check(os.Chdir(storeVolume))
	body, err := fetch("https://go.dev/dl/?mode=json", time.Minute)
	check(err)
	var releases []struct {
		Files []struct{ Filename, OS, Arch, Kind, SHA256 string }
	}
	check(json.Unmarshal(body, &releases))
	var archive, sum string
	for _, file := range releases[0].Files {
		if file.OS == "linux" && file.Arch == "arm64" && file.Kind == "archive" {
			archive, sum = file.Filename, file.SHA256
			break
		}
	}
	check(verified("https://go.dev/dl/"+archive, archive, sum))
	must("tar", "-xzf", archive)
	check(os.Remove(archive))
	for name, value := range map[string]string{"PATH": storeVolume + "/go/bin:" + os.Getenv("PATH"), "GOPATH": storeVolume + "/gopath", "GOCACHE": storeVolume + "/gocache",
		"GOFLAGS": "-mod=mod", "CGO_ENABLED": "0", "GOTOOLCHAIN": "local"} {
		check(os.Setenv(name, value))
	}
	check(os.Unsetenv("GOROOT"))
	note(read("go", "version") + " passed its checksum.")

	must("git", "clone", "-q", "https://github.com/pingcap/go-ycsb", "src-ycsb")
	must("git", "-C", "src-ycsb", "checkout", "-q", "f030f9942393a8febbf4365c2d582711723159f5")
	must("git", "-C", "src-ycsb", "apply", repositoryPath+"/benchmark/go-ycsb.patch")
	must("cp", "-r", "src-ycsb/workloads", workloads)
	runIn("src-ycsb", "go", "mod", "edit", "-require=GoLogDB/benchmark@v0.0.0", "-replace=GoLogDB/benchmark="+repositoryPath+"/benchmark", "-require=GoLogDB@v0.0.0", "-replace=GoLogDB="+repositoryPath)
	runIn("src-ycsb", "go", "build", "-o", bench+"/bin/", "./cmd/go-ycsb")
	runIn(repositoryPath+"/benchmark", "go", "build", "-o", bench+"/bin/", "./cmd/benchmark", "./cmd/server-control-endpoint", "./cmd/operation-benchmark", "./cmd/create-project-credential", "./cmd/synchronous-writes")
	if role == "server" {
		runIn(repositoryPath, "go", "build", "-o", bench+"/bin/gologdb", ".")
		const etcdVersion = "v3.7.5"
		const etcdRelease = "etcd-" + etcdVersion + "-linux-arm64"
		check(verified("https://github.com/etcd-io/etcd/releases/download/"+etcdVersion+"/"+etcdRelease+".tar.gz", "etcd.tgz", "f213bf7cad661ff125d07dae8f9453425861a214e27946eab7d71babba20b9db"))
		must("tar", "-xzf", "etcd.tgz", "--strip-components=1", "-C", bench+"/bin", etcdRelease+"/etcd")
		check(os.Remove("etcd.tgz"))
		check(verified("https://github.com/valkey-io/valkey/archive/refs/tags/9.2.2.tar.gz", "valkey.tgz", "3f9c5968701a17f16497f77396e2d1ea658c65533a455a0584d7d93fb6c072c8"))
		check(os.Mkdir("valkey-src", 0o755))
		must("tar", "-xzf", "valkey.tgz", "--strip-components=1", "-C", "valkey-src")
		must("make", "-s", "-C", "valkey-src", "-j"+read("nproc"), "BUILD_TLS=yes", "valkey-server")
		must("cp", "valkey-src/src/valkey-server", bench+"/bin/")
		check(os.Remove("valkey.tgz"))
		check(os.RemoveAll("valkey-src"))
	}
	note("The benchmark programs are built.")

	if role == "server" {
		write := func(path, text string) { check(os.WriteFile(path, []byte(text), 0o644)) }
		write(bench+"/ip", address+"\n")
		key := []string{"-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"}
		must("openssl", append(append([]string{"req", "-x509"}, key...), "-keyout", bench+"/ca.key", "-out", bench+"/pub/ca.pem", "-days", "2", "-subj", "/CN=bench-ca")...)
		must("openssl", append(append([]string{"req"}, key...), "-keyout", bench+"/server.key", "-out", bench+"/server.csr", "-subj", "/CN=bench-server")...)
		write(bench+"/san.cnf", "subjectAltName=IP:"+address+",IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
		must("openssl", "x509", "-req", "-in", bench+"/server.csr", "-CA", bench+"/pub/ca.pem", "-CAkey", bench+"/ca.key", "-CAcreateserial", "-days", "2", "-out", bench+"/server.pem", "-extfile", bench+"/san.cnf")
		password := func() string {
			random := make([]byte, 24)
			rand.Read(random)
			return base64.StdEncoding.EncodeToString(random)
		}
		write(bench+"/adminpw", password())
		write(bench+"/pub/projpw", password())
		must("cp", bench+"/server.pem", bench+"/server.key", bench+"/pub/")
		write(bench+"/pub/replpw", password())
		check(hashAtTerminal(readValue(bench+"/adminpw"), bench+"/adminhash"))
		check(hashAtTerminal(readValue(bench+"/pub/replpw"), bench+"/replhash"))
		ports := gologdbPort + ", " + valkeyPort + ", " + etcdPort
		must("nft", "add", "table", "inet", "bench")
		must("nft", "add chain inet bench in { type filter hook input priority 0; }")
		must("nft", "add chain inet bench out { type filter hook output priority 0; }")
		must("nft", "add", "counter", "inet", "bench", "cin")
		must("nft", "add", "counter", "inet", "bench", "cout")
		must("nft", `add rule inet bench in iifname != "lo" tcp dport { `+ports+` } counter name cin`)
		must("nft", `add rule inet bench out oifname != "lo" tcp sport { `+ports+` } counter name cout`)
	}
	check(os.WriteFile(bench+"/pub/ready", nil, 0o644))
	must("systemd-run", "--unit=bench-server-control-endpoint", "-p", "LimitNOFILE=65536", "--setenv=STORE_VOLUME", "--setenv=HOME", bench+"/bin/server-control-endpoint", bench)
	note("The instance is ready at " + address + ".")
	if role != "server" {
		return
	}

	tag, plan, store := arguments[2], arguments[3], arguments[4]
	switch plan {
	case "in-process", "syncinprocess", "readbuffers":
		_, err := startSession(bench+"/out/"+plan+".log", bench+"/bin/benchmark", "server", plan+"-run", tag, store)
		check(err)
		note("The " + plan + " run is started.")
		return
	case "replica":
		return
	}
	for {
		body, err := fetch(actionURL(arguments[0], append([]string{"run-plan", arguments[1], tag, address, plan, store}, arguments[5:]...)...), 10*time.Second)
		if err == nil {
			os.Stdout.Write(body)
			break
		}
		fmt.Fprintln(os.Stderr, err)
		time.Sleep(10 * time.Second)
	}
	note("The run-plan action is started.")
}
