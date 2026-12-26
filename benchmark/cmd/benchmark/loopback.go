package main

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// A loopbackDesign is what one instance runs in loopback mode: the CPUs of the server and of the load generator,
// the server's memory limit in KiB, the plan of the network stores, and whether the in-process stores follow.
type loopbackDesign struct {
	serverCPUs, loadGeneratorCPUs string
	memoryKiB                     int
	plan                          string
	inProcess                     bool
}

// docs/benchmarks.md states the machines whose memory these limits equal.
var loopbackDesigns = map[string]loopbackDesign{
	"one-processor":  {"0", "1-3", 3848532, "item1", true},
	"four-processor": {"0-3", "4-7", 15996892, "scale", false},
}

// loopbackServers are the network stores, each with a part of the command line of its server.
var loopbackServers = []struct{ store, process string }{{"gologdb-tls", "gologdb"}, {"etcd", "etcd"}, {"valkey-always", "valkey-server"}}

// rotated returns the items starting at index, so that each instance runs them in another order.
func rotated[T any](items []T, index int) []T {
	start := index % len(items)
	return slices.Concat(items[start:], items[:start])
}

// loopback runs a design on a prepared server instance, with each load generator on the same instance:
// benchmark loopback INDEX DESIGN. It leaves its results in the control endpoint's directory and ends with the
// file loopback.done there.
func loopback(arguments []string) {
	requireArguments(arguments, 2)
	index := int(integer(arguments[0]))
	design, found := loopbackDesigns[arguments[1]]
	if !found {
		fail("The design " + arguments[1] + " is unknown.")
	}
	results := bench + "/pub"
	must := func(name string, arguments ...string) {
		if err := run(name, arguments...); err != nil {
			fail(err)
		}
	}
	note := func(line string) {
		writeLine(results+"/checks.txt", os.O_APPEND, time.Now().UTC().Format("15:04:05")+" "+line)
	}
	cgroupProperties := []string{"AllowedCPUs=" + design.serverCPUs, "MemoryMax=" + strconv.Itoa(design.memoryKiB) + "K", "MemorySwapMax=0"}
	// The stores that the control endpoint starts stay in its cgroup.
	must("systemctl", append([]string{"set-property", "--runtime", "bench-server-control-endpoint.service"}, cgroupProperties...)...)

	unitGroup := func(unit string) string { return "/sys/fs/cgroup/system.slice/" + unit }
	observe := func(unit, pattern string) {
		group := unitGroup(unit)
		var processes []string
		for process := range strings.FieldsSeq(readValue(group + "/cgroup.procs")) {
			command := strings.ReplaceAll(readValue("/proc/"+process+"/cmdline"), "\x00", " ")
			if !strings.Contains(command, pattern) {
				continue
			}
			for line := range strings.Lines(readValue("/proc/" + process + "/status")) {
				if strings.HasPrefix(line, "Cpus_allowed_list") {
					processes = append(processes, strings.Fields(command)[0]+" cpus="+strings.Fields(line)[1])
				}
			}
		}
		note(fmt.Sprintf("%s memory.max=%s processes=%s", unit, readValue(group+"/memory.max"), strings.Join(processes, ", ")))
	}
	recordMemory := func(label, unit string) {
		group := unitGroup(unit)
		note(fmt.Sprintf("%s %s memory.peak=%s events=%s", label, unit, readValue(group+"/memory.peak"), strings.ReplaceAll(readValue(group+"/memory.events"), "\n", ",")))
	}
	removeDataAndDropCache := func() {
		removeAll(data)
		syscall.Sync()
		if err := os.WriteFile("/proc/sys/vm/drop_caches", []byte("3\n"), 0o644); err != nil {
			fail(err)
		}
	}
	// runUnit runs a command in a unit of its own and calls during 20 seconds after it starts.
	runUnit := func(unit string, properties []string, during func(), program ...string) {
		options := []string{"--wait", "--collect", "--quiet", "--unit=" + unit, "--setenv=HOME=/root", "--setenv=STORE_VOLUME=" + storeVolume,
			"--setenv=RECORDS=" + records, "--setenv=SECS=" + seconds, "-p", "LimitNOFILE=65536"}
		for _, property := range properties {
			options = append(options, "-p", property)
		}
		process := command("systemd-run", append(options, program...)...)
		if err := process.Start(); err != nil {
			fail(err)
		}
		done := make(chan error, 1)
		go func() { done <- process.Wait() }()
		select {
		case err := <-done:
			note(fmt.Sprintf("%s ended early with %v", unit, err))
			return
		case <-time.After(20 * time.Second):
			during()
		}
		note(fmt.Sprintf("%s ended with %v", unit, <-done))
	}

	note(fmt.Sprintf("instance %d design %s kernel=%s", index, arguments[1], readValue("/proc/sys/kernel/osrelease")))
	for _, server := range rotated(loopbackServers, index) {
		store := server.store
		removeDataAndDropCache()
		name := arguments[1] + "-" + store
		unit := "bench-loadgen-" + store + ".service"
		runUnit(unit, []string{"AllowedCPUs=" + design.loadGeneratorCPUs}, func() {
			observe("bench-server-control-endpoint.service", server.process)
			observe(unit, "go-ycsb")
		}, bench+"/bin/benchmark", "run-plan", name, arguments[1], "127.0.0.1", design.plan, store)
		recordMemory(store, "bench-server-control-endpoint.service")
		must("cp", bench+"/run/"+name+"/results.txt", results+"/"+name+".txt")
	}
	if design.inProcess {
		for _, store := range rotated(slices.Sorted(maps.Keys(inProcessStores)), index) {
			removeDataAndDropCache()
			removeAll(bench + "/out/results.txt")
			unit := "bench-in-process-" + store + ".service"
			runUnit(unit, cgroupProperties, func() {
				observe(unit, "go-ycsb")
				recordMemory(store+" after 20 seconds", unit)
			}, bench+"/bin/benchmark", "server", "in-process-run", "in-process", store)
			must("cp", bench+"/out/results.txt", results+"/in-process-"+store+".txt")
		}
	}
	writeLine(results+"/loopback.done", os.O_TRUNC, "done")
}
