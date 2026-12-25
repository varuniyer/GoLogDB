package main

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// runPlan runs on the load generator and runs one plan against one server instance:
// benchmark run-plan NAME TAG SERVER_IP PLAN STORE [REPLICA_IP], where PLAN names one or more of item1, scale,
// operation-benchmark, nofinish, badger, and sync, joined by _.
func runPlan(arguments []string) {
	requireArguments(arguments, 5)
	name, tag, server, plans, store, replicas := arguments[0], arguments[1], arguments[2], arguments[3], arguments[4], arguments[5:]
	out := bench + "/run/" + name
	makeDirectories(out)
	control := func(action ...string) (string, error) {
		body, err := fetch(actionURL(server, action...), 600*time.Second)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		return strings.TrimRight(string(body), "\n"), err
	}
	reply := func(action ...string) string {
		text, _ := control(action...)
		return text
	}
	runner := newWorkloadRunner(out, tag, func() string { return reply("counters") })
	raiseFileLimit()

	for {
		if _, err := fetch(fileURL(server, "ready"), 5*time.Second); err == nil {
			break
		}
		time.Sleep(5 * time.Second)
	}
	authority, password := bench+"/ca-"+name+".pem", bench+"/projpw-"+name
	certificate, key := bench+"/server-"+name+".pem", bench+"/server-"+name+".key"
	for published, path := range map[string]string{"ca.pem": authority, "projpw": password, "server.pem": certificate, "server.key": key} {
		if err := download(fileURL(server, published), path, 0); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}
	clock := func() string { return time.Now().UTC().Format("15:04:05") }
	runner.say(fmt.Sprintf("I %s run-plan starts plan=%s %s %s records=%s secs=%s nproc=%d", tag, plans, store, clock(), records, seconds, runtime.NumCPU()))
	runner.say("I " + tag + " The server reports " + reply("info") + ".")

	startStore := func(label, start string, action ...string) bool {
		printed, err := control(append([]string{"start"}, action...)...)
		if printed != "" {
			printed += "\n"
		}
		if writeError := os.WriteFile(out+"/"+start+".start.txt", []byte(printed), 0o644); writeError != nil {
			fail(writeError)
		}
		if err == nil {
			return true
		}
		lines := strings.SplitAfter(strings.TrimSuffix(printed, "\n")+"\n", "\n")
		lines = lines[:len(lines)-1]
		runner.say("E " + tag + ":" + label + " start failed: " + strings.ReplaceAll(strings.Join(lines[max(0, len(lines)-3):], ""), "\n", " "))
		reply("stop")
		return false
	}
	end := func(store string) {
		runner.say("D " + tag + ":" + store + " ended with " + reply("stop") + ".")
	}
	begin := func(store string) bool {
		switch {
		case store == "gologdb-tls":
			runner.database, runner.properties = "gologdb", []string{"-p", "gologdb.address=" + server + ":" + gologdbPort, "-p", "gologdb.certificate_authority_file=" + authority, "-p", "gologdb.password_file=" + password}
		case strings.HasPrefix(store, "valkey-"):
			runner.database, runner.properties = "redis", []string{"-p", "redis.addr=" + server + ":" + valkeyPort, "-p", "redis.tls_ca=" + authority}
		case store == "etcd":
			runner.database, runner.properties = "etcd", []string{"-p", "etcd.endpoints=https://" + server + ":" + etcdPort, "-p", "etcd.cacert_file=" + authority, "-p", "etcd.cert_file=" + certificate, "-p", "etcd.key_file=" + key}
		}
		if !startStore(store, store, store) {
			return false
		}
		runner.recordCount = integer(records)
		runner.loadPhase(store)
		runner.say("D " + tag + ":" + store + " holds the loaded records and reports " + runner.statisticsLine() + ".")
		return true
	}

	connection := []string{"-address", server + ":" + gologdbPort, "-certificate-authority-file", authority, "-password-file", password}
	measure := func(standardError bool, mode ...string) {
		runner.sayOutput(exec.Command(bench+"/bin/operation-benchmark", slices.Concat(mode, connection,
			[]string{"-control-address", controlURL(server), "-seconds", environment("T2SECS", "15")})...), tag+" ", "", standardError)
	}

	for _, plan := range strings.FieldsFunc(plans, func(r rune) bool { return r == '_' || r == ' ' }) {
		switch plan {
		case "item1":
			if !begin(store) {
				os.Exit(1)
			}
			for round := 1; round <= 5; round++ {
				for _, workload := range workloadOrder {
					for _, threads := range []int{1, 64} {
						runner.runWorkload(store, workload, threads, "r"+strconv.Itoa(round))
					}
				}
			}
			end(store)
		case "scale":
			if !begin(store) {
				os.Exit(1)
			}
			for _, workload := range []string{"a", "b", "c", "d", "f"} {
				for round := 1; round <= 3; round++ {
					runner.runWorkload(store, workload, 64, "r"+strconv.Itoa(round))
				}
			}
			end(store)
		case "nofinish":
			runner.noFinish()
			if store == "etcd" && begin(store) {
				for _, threads := range []int{1, 64} {
					runner.runWorkload(store, "a", threads, "nofinish")
				}
				reply("stop")
			}
		case "badger":
			// Badger runs inside the go-ycsb process on the server instance, which saves its lines when it ends.
			reply("badger", tag)
			saved := out + "/badger.done"
			for download(fileURL(server, "badger.done"), saved, 0) != nil {
				time.Sleep(20 * time.Second)
			}
			for line := range strings.Lines(readValue(saved)) {
				line = strings.TrimSuffix(line, "\n")
				if len(line) > 1 && line[1] == ' ' && strings.IndexByte("IRLDXE", line[0]) >= 0 {
					runner.say(strings.Trim(line, " \t"))
				}
			}
		case "sync":
			for round := 1; round <= 5; round++ {
				for _, mode := range []string{"asynchronous", "synchronous"} {
					action := []string{"gologdb-tls"}
					if mode == "synchronous" {
						action = append([]string{"gologdb-sync"}, replicas...)
					}
					if !startStore(mode, "sync", action...) {
						os.Exit(1)
					}
					runner.sayOutput(exec.Command(bench+"/bin/synchronous-writes", slices.Concat(connection,
						[]string{"-seconds", environment("SYNCSECS", "10"), "-label", mode + " r" + strconv.Itoa(round)})...), tag+" ", "", true)
					reply("stop")
				}
			}
		case "operation-benchmark":
			if _, err := control("start", "gologdb-tls"); err != nil {
				os.Exit(1)
			}
			measure(false, "-mode", "load")
			measure(true, "-variants", "extended,plain")
			end("gologdb-tls")
		}
	}
	runner.say("I " + tag + " run-plan done plan=" + plans + " " + store + " " + clock())
}
