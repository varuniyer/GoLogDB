package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// bench is the directory of an instance's programs, inputs, and results.
const bench = "/opt/bench"

func makeDirectories(paths ...string) {
	for _, path := range paths {
		if err := os.MkdirAll(path, 0o755); err != nil {
			fail(err)
		}
	}
}

func removeAll(path string) {
	if err := os.RemoveAll(path); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}

// startSession starts a command in a session of its own with both outputs in the file log, and returns its
// process, which outlives this one.
func startSession(log, name string, arguments ...string) (*exec.Cmd, error) {
	file, err := os.Create(log)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	process := exec.Command(name, arguments...)
	process.Stdout, process.Stderr = file, file
	process.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	return process, process.Start()
}

// accepting reports whether a loopback port takes a connection within the attempts.
func accepting(port string, attempts int, pause time.Duration) bool {
	for range attempts {
		connection, err := net.DialTimeout("tcp", "127.0.0.1:"+port, time.Second)
		if err == nil {
			connection.Close()
			return true
		}
		time.Sleep(pause)
	}
	return false
}

// readValue returns a file's text without its final newlines, and an empty string for a file that does not exist.
func readValue(path string) string {
	text, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		fmt.Fprintln(os.Stderr, err)
	}
	return strings.TrimRight(string(text), "\n")
}

var (
	storeDirectory = bench + "/store"
	processFile    = storeDirectory + "/store.pid"
	storeLog       = storeDirectory + "/store.log"
)

// launch starts a store in a session of its own and records its process ID, which is also its session ID.
func launch(name string, arguments ...string) {
	process, err := startSession(storeLog, name, arguments...)
	if err != nil {
		fail(err)
	}
	if err := os.WriteFile(processFile, []byte(strconv.Itoa(process.Process.Pid)+"\n"), 0o644); err != nil {
		fail(err)
	}
}

func awaitPort(port string) {
	if accepting(port, 240, 500*time.Millisecond) {
		return
	}
	fmt.Println("The port " + port + " never opened.")
	_ = run("tail", "-5", storeLog)
	os.Exit(1)
}

// createCredential sets the project's credential on the loopback server at port, with its output in log. The
// transport arguments name what the connection verifies.
func createCredential(log io.Writer, port string, transport ...string) error {
	process := exec.Command(bench+"/bin/create-project-credential", append([]string{"-address", "127.0.0.1:" + port,
		"-admin-password-file", bench + "/adminpw", "-password-file", bench + "/pub/projpw"}, transport...)...)
	process.Stdout, process.Stderr = log, log
	return process.Run()
}

// finish copies the results to the files that the control endpoint serves, under name.
func finish(runner *workloadRunner, name string) {
	if err := run("cp", runner.out+"/results.txt", bench+"/pub/"+name); err != nil {
		fail(err)
	}
}

// serverAction runs one named action on a server instance, which the control endpoint or start-instance.sh asks for.
func serverAction(arguments []string) {
	out := bench + "/out"
	makeDirectories(out, storeDirectory)
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Cur: 65536, Max: 65536}); err != nil {
		fmt.Fprintln(os.Stderr, "Raising the limit of open files failed:", err)
	}
	badger := []string{"-p", "badger.dir=" + data + "/badger", "-p", "badger.sync_writes=true"}
	requireArguments(arguments, 1)
	action := arguments[0]
	authority := []string{"-certificate-authority-file", bench + "/pub/ca.pem"}
	// tagged returns a runner of the run that the tag in the action's first argument names.
	tagged := func() *workloadRunner {
		requireArguments(arguments, 2)
		return newWorkloadRunner(out, arguments[1])
	}
	freshData := func() {
		removeAll(data)
		makeDirectories(data)
	}
	emptyResults := func() {
		if err := os.WriteFile(out+"/results.txt", nil, 0o644); err != nil {
			fail(err)
		}
	}
	tls := []string{"-listen", "0.0.0.0:" + gologdbPort, "-certificate", bench + "/server.pem", "-key", bench + "/server.key"}
	gologdb := []string{"-data-directory", data, "-admin-password-hash", bench + "/adminhash"}
	switch action {
	case "start":
		requireArguments(arguments, 2)
		store := arguments[1]
		freshData()
		switch store {
		case "gologdb-tls":
			launch(bench+"/bin/gologdb", slices.Concat(gologdb, tls)...)
			awaitPort(gologdbPort)
			if createCredential(os.Stderr, gologdbPort, authority...) != nil {
				os.Exit(1)
			}
		case "gologdb-sync":
			requireArguments(arguments, 3)
			// The primary answers no write before the replica is up to date, so the replica starts before the project's credential is set.
			launch(bench+"/bin/gologdb", slices.Concat(gologdb, tls, []string{"-replication-password-hash", bench + "/replhash", "-replication-networks", "172.31.0.0/16", "-synchronous-replicas", "1"})...)
			awaitPort(gologdbPort)
			if err := os.WriteFile(bench+"/replica.ip", []byte(arguments[2]+"\n"), 0o644); err != nil {
				fail(err)
			}
			body, err := fetch(actionURL(arguments[2], "start-replica", readValue(bench+"/ip")), 60*time.Second)
			if err != nil {
				fail("The replica did not start.")
			}
			os.Stdout.Write(body)
			for attempt := 1; createCredential(io.Discard, gologdbPort, authority...) != nil; attempt++ {
				if attempt == 120 {
					fail("The replica never became up to date.")
				}
				time.Sleep(time.Second)
			}
		case "valkey-always":
			launch(bench+"/bin/valkey-server", "--port", "0", "--tls-port", valkeyPort, "--tls-cert-file", bench+"/server.pem", "--tls-key-file", bench+"/server.key", "--tls-ca-cert-file", bench+"/pub/ca.pem",
				"--tls-auth-clients", "no", "--bind", "0.0.0.0", "--protected-mode", "no", "--dir", data, "--appendonly", "yes", "--appendfsync", "always", "--save", "")
			awaitPort(valkeyPort)
		case "etcd":
			launch(bench+"/bin/etcd", "--data-dir", data, "--cert-file", bench+"/server.pem", "--key-file", bench+"/server.key", "--listen-client-urls", "https://0.0.0.0:"+etcdPort,
				"--advertise-client-urls", "https://"+readValue(bench+"/ip")+":"+etcdPort, "--quota-backend-bytes", "8589934592", "--log-level", "warn")
			awaitPort(etcdPort)
		default:
			fmt.Println("The store " + store + " is unknown.")
			os.Exit(1)
		}
		fmt.Println("The store " + store + " started.")
	case "counters":
		fmt.Println(statisticsLine())
	case "info":
		// A program that is missing leaves its field empty.
		field := func(name string, arguments ...string) string {
			text, _ := output(name, arguments...)
			return text
		}
		var memory string
		for line := range strings.Lines(readValue("/proc/meminfo")) {
			if strings.HasPrefix(line, "MemTotal") {
				memory = strings.Fields(line)[1]
			}
		}
		underscored := func(text string) string { return strings.ReplaceAll(text, " ", "_") }
		valkey := field(bench+"/bin/valkey-server", "--version")
		etcd, _, _ := strings.Cut(field(bench+"/bin/etcd", "--version"), "\n")
		fmt.Printf("kernel=%s nproc=%d mem_kb=%s fs=%s %s %s %s gologdb=%s selinux=%s\n", readValue("/proc/sys/kernel/osrelease"), runtime.NumCPU(), memory,
			strings.ReplaceAll(field("findmnt", "-no", "FSTYPE,OPTIONS", "-T", storeVolume), " ", ":"), underscored(valkey[:min(len(valkey), 40)]), underscored(etcd),
			underscored(field(storeVolume+"/go/bin/go", "version")), field("git", "-C", repository, "rev-parse", "--short", "HEAD"), field("getenforce"))
	case "start-replica":
		requireArguments(arguments, 2)
		primary := arguments[1]
		freshData()
		for name, path := range map[string]string{"ca.pem": bench + "/primary-ca.pem", "replpw": bench + "/replpw"} {
			body, err := fetch("http://"+primary+":8000/file?name="+name, 0)
			if err == nil {
				err = os.WriteFile(path, body, 0o644)
			}
			if err != nil {
				fail(err)
			}
		}
		if err := os.Chmod(bench+"/replpw", 0o600); err != nil {
			fail(err)
		}
		launch(bench+"/bin/gologdb", slices.Concat(gologdb, []string{"-replica-of", primary + ":" + gologdbPort, "-replica-password-file", bench + "/replpw", "-replica-certificate-authority-file", bench + "/primary-ca.pem", "-replica-synchronous"}, tls)...)
		awaitPort(gologdbPort)
		fmt.Println("The replica started.")
	case "netreset":
		_ = exec.Command("nft", "reset", "counters", "table", "inet", "bench").Run()
		fmt.Println("The network counters were reset.")
	case "stop":
		line := statisticsLine()
		replicaFile := bench + "/replica.ip"
		if replica, err := os.ReadFile(replicaFile); err == nil {
			if _, err := fetch(actionURL(strings.TrimSpace(string(replica)), "stop"), 120*time.Second); err != nil {
				fmt.Fprintln(os.Stderr, err)
			}
			removeAll(replicaFile)
		}
		if started, err := os.ReadFile(processFile); err == nil {
			sessionID := strings.TrimSpace(string(started))
			if err := syscall.Kill(int(integer(sessionID)), syscall.SIGTERM); err != nil {
				fmt.Fprintln(os.Stderr, "The store could not be signaled:", err)
			}
			for i := 1; i <= 120; i++ {
				// pgrep exits 1 when the session holds no process.
				list, _ := exec.Command("pgrep", "-s", sessionID).Output()
				processes := strings.Fields(string(list))
				if len(processes) == 0 {
					break
				}
				if i == 100 {
					for _, process := range processes {
						_ = syscall.Kill(int(integer(process)), syscall.SIGKILL)
					}
				}
				time.Sleep(500 * time.Millisecond)
			}
			removeAll(processFile)
		}
		removeAll(data)
		fmt.Println(line)
	case "run-plan":
		if _, err := startSession(os.DevNull, bench+"/run-plan.sh", arguments[1:]...); err != nil {
			fail(err)
		}
		fmt.Println("The job started.")
	case "badger":
		requireArguments(arguments, 2)
		self, err := os.Executable()
		if err == nil {
			_, err = startSession(out+"/badger.log", self, "server", "badger-run", arguments[1])
		}
		if err != nil {
			fail(err)
		}
		fmt.Println("The job started.")
	case "badger-run":
		runner := tagged()
		runner.database, runner.properties = "badger", badger
		for _, variant := range []string{"nofinish", "finish"} {
			freshData()
			runner.recordCount = integer(records)
			// The finish variant keeps the nofinish settings, which the variant before it left.
			if variant == "nofinish" {
				replacer := strings.NewReplacer("finishoperations=true", "finishoperations=false", "badger.retry=true", "badger.retry=false")
				for i, argument := range runner.base {
					runner.base[i] = replacer.Replace(argument)
				}
			}
			store := "badger-" + variant
			runner.loadPhase(store)
			for _, workload := range strings.Fields(environment("BADGER_WLS", "a b f")) {
				runner.runWorkload(store, workload, 64, "r1")
			}
			if variant == "finish" {
				for _, workload := range []string{"c", "d", "e"} {
					runner.runWorkload(store, workload, 64, "r1")
				}
				for _, workload := range workloadOrder {
					runner.runWorkload(store, workload, 1, "r1")
				}
			}
			removeAll(data)
		}
		runner.say("I " + runner.tag + " The badger run is done.")
		finish(runner, "badger.done")
	case "embedded-run":
		runner := tagged()
		requireArguments(arguments, 3)
		runner.database = arguments[2]
		freshData()
		var found bool
		runner.properties, found = map[string][]string{
			"boltdb":       {"-p", "bolt.path=" + data + "/bolt.db"},
			"badger":       badger,
			"gologdbstore": {"-p", "gologdbstore.dir=" + data + "/store"},
			"pebble":       {"-p", "pebble.dir=" + data + "/pebble"},
		}[runner.database]
		if !found {
			fail("The store " + runner.database + " is unknown.")
		}
		runner.loadPhase(runner.database)
		runner.say(fmt.Sprintf("D %s:%s holds the loaded records, which take %s bytes.", runner.tag, runner.database, dataSize()))
		for _, threads := range []int{64, 1} {
			for round := 1; round <= 5; round++ {
				for _, workload := range workloadOrder {
					runner.runWorkload(runner.database, workload, threads, "r"+strconv.Itoa(round))
				}
			}
		}
		runner.say("I " + runner.tag + " The " + runner.database + " embedded run is done.")
		finish(runner, "embedded.done")
	case "syncinprocess-run":
		runner := tagged()
		emptyResults()
		directories := []string{data + "/inprocess", "/dev/shm/inprocess"}
		makeDirectories(directories...)
		for _, directory := range directories {
			mounted, _ := output("findmnt", "-no", "FSTYPE,SOURCE", "-T", directory)
			runner.say("I " + runner.tag + " The synchronous in-process run is on " + directory + ", which is " + strings.ReplaceAll(mounted, " ", ":") + ".")
			test := exec.Command("go", "test", "-timeout", "60m", "-run", "TestMeasureSynchronousWrites", "-v", ".")
			test.Dir, test.Env = repository, append(os.Environ(), "GOLOGDB_MEASURE=1", "TMPDIR="+directory)
			results, err := test.CombinedOutput()
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
			}
			for line := range strings.Lines(string(results)) {
				if strings.HasPrefix(line, "RESULT") {
					runner.say("Y " + runner.tag + " " + directory + " " + strings.Trim(line, " \t\n"))
				}
			}
		}
		runner.say("I " + runner.tag + " The synchronous in-process run is done.")
		finish(runner, "syncinprocess.done")
	case "readbuffers-run":
		runner := tagged()
		emptyResults()
		directory := storeVolume + "/readbuffers"
		removeAll(directory)
		makeDirectories(directory)
		source := directory + "/src"
		if err := run("cp", "-r", repository, source); err != nil {
			fail(err)
		}
		removeAll(source + "/.git")
		if err := run("cp", bench+"/memory-endpoint.go.txt", source+"/memory_endpoint.go"); err != nil {
			fail(err)
		}
		build := command("go", "build", "-o", directory+"/gologdb", ".")
		build.Dir = source
		if err := build.Run(); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		runner.say("I " + runner.tag + " The debug server is built.")
		self, err := os.Executable()
		if err != nil {
			fail(err)
		}
		for round := 1; round <= 5; round++ {
			// A failed round leaves the later rounds to run.
			_ = run(self, "readbuffers", strconv.Itoa(round), "30", directory)
		}
		runner.say("I " + runner.tag + " The read buffers run is done.")
		finish(runner, "readbuffers.done")
	default:
		fmt.Println("This action is unknown.")
		os.Exit(1)
	}
}
