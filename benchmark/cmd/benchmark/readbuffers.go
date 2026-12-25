package main

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// readBuffers runs one fresh server on processor 0 with its data directory in memory, loads it, and runs workloads C
// and E at 64 and 256 threads from go-ycsb on processors 1 to 3. Each run prints one line with the allocation, the
// collector's share, and the peak PSS. benchmark readbuffers ROUND SECONDS DIRECTORY
func readBuffers(arguments []string) {
	requireArguments(arguments, 3)
	round, limit, directory := arguments[0], arguments[1], arguments[2]
	runner := newWorkloadRunner(bench+"/out", "")
	memoryDirectory := "/dev/shm/readbuffers-" + round
	const port, debug = "7012", "127.0.0.1:6072"
	out := directory + "/r" + round
	removeAll(memoryDirectory)
	makeDirectories(memoryDirectory, out)
	server, err := startSession(out+"/server.log", "taskset", "-c", "0", "env", "GOLOGDB_DEBUG="+debug, directory+"/gologdb", "-data-directory", memoryDirectory,
		"-admin-password-hash", bench+"/adminhash", "-listen", "127.0.0.1:"+port)
	if err != nil {
		fail(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = server.Wait()
		close(exited)
	}()
	accepting(port, 100, 200*time.Millisecond)
	if createCredential(os.Stderr, port) != nil {
		runner.say("E The project credential of the read buffers run " + round + " could not be set.")
		_ = server.Process.Signal(syscall.SIGTERM)
		os.Exit(1)
	}
	properties := []string{"-p", "gologdb.address=127.0.0.1:" + port, "-p", "gologdb.password_file=" + bench + "/pub/projpw", "-p", "writeallfields=true", "-p", "maxscanlength=100", "--interval", "100000"}
	// loadGenerator runs a command on processors 1 to 3 with both outputs in the file path.
	loadGenerator := func(path string, arguments ...string) {
		file, err := os.Create(path)
		if err != nil {
			fail(err)
		}
		defer file.Close()
		process := exec.Command("taskset", append([]string{"-c", "1-3"}, arguments...)...)
		process.Stdout, process.Stderr = file, file
		// timeout ends each run with a signal, and the run's output shows what go-ycsb printed.
		_ = process.Run()
	}
	loadGenerator(out+"/load.txt", append([]string{bench + "/bin/go-ycsb", "load", "gologdb", "-P", workloads + "/workloada"}, append(properties, "-p", "recordcount="+records, "--threads", "64")...)...)
	recordCount := integer(records)
	time.Sleep(8 * time.Second)
	for _, spec := range []string{"c:64", "c:256", "e:64", "e:256"} {
		workload, threads, _ := strings.Cut(spec, ":")
		tag := workload + threads
		counters := func(moment string) string { return out + "/mem." + tag + "." + moment + ".json" }
		readCounters := func(moment string) {
			body, _ := fetch("http://"+debug+"/mem", 0)
			if err := os.WriteFile(counters(moment), body, 0o644); err != nil {
				fail(err)
			}
		}
		readCounters("before")
		stop, sampled := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(sampled)
			for {
				select {
				case <-exited:
					return
				case <-stop:
					return
				default:
				}
				rollup, _ := os.ReadFile("/proc/" + strconv.Itoa(server.Process.Pid) + "/smaps_rollup")
				for line := range strings.Lines(string(rollup)) {
					if strings.HasPrefix(line, "Pss:") {
						writeLine(out+"/pss."+tag, os.O_APPEND, strings.Fields(line)[1])
					}
				}
				select {
				case <-stop:
					return
				case <-time.After(time.Second):
				}
			}
		}()
		result := out + "/run." + tag + ".txt"
		loadGenerator(result, append([]string{"timeout", "-s", "TERM", "-k", "40", limit, bench + "/bin/go-ycsb", "run", "gologdb", "-P", workloads + "/workload" + workload},
			append(properties, "-p", "recordcount="+strconv.FormatInt(recordCount, 10), "-p", "operationcount=2000000000", "--threads", threads)...)...)
		readCounters("after")
		close(stop)
		<-sampled
		line := summary(result)
		recordCount += inserted(line)
		difference, _ := output("python3", "-I", bench+"/memory-difference.py", counters("before"), counters("after"), out+"/pss."+tag, line)
		runner.say(fmt.Sprintf("M r%s %s t%s %s %s", round, workload, threads, line, difference))
		time.Sleep(3 * time.Second)
	}
	_ = server.Process.Signal(syscall.SIGTERM)
	time.Sleep(3 * time.Second)
	removeAll(memoryDirectory)
}
