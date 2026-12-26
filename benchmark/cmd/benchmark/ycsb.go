package main

import (
	"bufio"
	"bytes"
	"cmp"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var (
	// storeVolume is the mount point of a server's data file system, which also holds the Go toolchain.
	storeVolume = environment("STORE_VOLUME", "/opt/store-volume")
	terminal    = environment("TTY", "/dev/ttyS0")
	records     = environment("RECORDS", "500000")
	seconds     = environment("SECS", "30")
	workloads   = bench + "/workloads"
	data        = storeVolume + "/data"
)

// repositoryPath is where user data clones this repository on an instance.
const repositoryPath = "/opt/gologdb"

// The client ports of gologdb, Valkey, and etcd.
const gologdbPort, valkeyPort, etcdPort = "7001", "6379", "2379"

// workloadOrder ends with D and E, which insert records, so the workloads before them run on the loaded records alone.
var workloadOrder = []string{"a", "b", "c", "f", "d", "e"}

var cpuField = regexp.MustCompile(`cpu=([0-9]+)/([0-9]+)/([0-9]+)`)

var insertCount = regexp.MustCompile(`INSERT:([0-9]+)`)

// A workloadRunner runs go-ycsb against one store after another and records their lines in the results file of
// its directory out. Its statisticsLine function returns the server's statistics line.
type workloadRunner struct {
	out, tag, database string
	properties, base   []string
	recordCount        int64
	statisticsLine     func() string
}

func newWorkloadRunner(out, tag string, statisticsLine func() string) *workloadRunner {
	return &workloadRunner{out: out, tag: tag, recordCount: integer(records), statisticsLine: statisticsLine,
		base: []string{"-p", "writeallfields=true", "-p", "debug.pprof=127.0.0.1:0", "-p", "maxscanlength=100", "-p", "finishoperations=true", "-p", "badger.retry=true", "-p", "silence=false", "--interval", "100000"}}
}

// noFinish makes the signal that ends a run cancel the operations under way.
func (runner *workloadRunner) noFinish() {
	replacer := strings.NewReplacer("finishoperations=true", "finishoperations=false", "badger.retry=true", "badger.retry=false")
	for i, argument := range runner.base {
		runner.base[i] = replacer.Replace(argument)
	}
}

func integer(text string) int64 {
	number, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		fail(err)
	}
	return number
}

func writeLine(path string, flags int, line string) {
	file, err := os.OpenFile(path, flags|os.O_WRONLY|os.O_CREATE, 0o644)
	if err == nil {
		_, err = file.WriteString(line + "\n")
		file.Close()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}

func (runner *workloadRunner) say(line string) {
	writeLine(runner.out+"/results.txt", os.O_APPEND, line)
	writeLine(terminal, os.O_TRUNC, line)
}

// cpu returns the busy, I/O wait, and total ticks of the processors that this process may run on, which are all
// of them unless a cpuset restricts it.
func cpu() (ticks [3]int64) {
	text, err := os.ReadFile("/proc/stat")
	if err != nil {
		fail(err)
	}
	var allowed unix.CPUSet
	if err := unix.SchedGetaffinity(0, &allowed); err != nil {
		fail(err)
	}
	for line := range strings.Lines(string(text)) {
		fields := strings.Fields(line)
		number, isProcessor := strings.CutPrefix(fields[0], "cpu")
		if !isProcessor || number == "" || !allowed.IsSet(int(integer(number))) {
			continue
		}
		for i, field := range fields[1:9] {
			value := integer(field)
			if i != 3 && i != 4 {
				ticks[0] += value
			}
			if i == 4 {
				ticks[1] += value
			}
			ticks[2] += value
		}
	}
	return ticks
}

// percentages returns the busy and I/O wait percentages between two readings of cpu.
func percentages(before, after [3]int64) string {
	total := after[2] - before[2] + 1
	return fmt.Sprintf("%d/%d", (after[0]-before[0])*100/total, (after[1]-before[1])*100/total)
}

// ycsb runs go-ycsb with its output in the file out. A SIGTERM ends a run after its seconds, or a load, which has
// none, after 3000, and a SIGKILL follows 40 seconds later.
func ycsb(out string, limit time.Duration, arguments ...string) {
	file, err := os.Create(out)
	if err != nil {
		fail(err)
	}
	defer file.Close()
	process := command(bench+"/bin/go-ycsb", arguments...)
	process.Stdout, process.Stderr = file, file
	if err := process.Start(); err != nil {
		fmt.Fprintln(file, err)
		return
	}
	done := make(chan struct{})
	go func() {
		_ = process.Wait()
		close(done)
	}()
	select {
	case <-done:
		return
	case <-time.After(limit):
		_ = process.Process.Signal(syscall.SIGTERM)
	}
	select {
	case <-done:
		return
	case <-time.After(40 * time.Second):
		_ = process.Process.Kill()
	}
	<-done
}

// summary returns each operation of a go-ycsb run as name:count:ops:p50:p99 followed by a space.
func summary(path string) string {
	text, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	var finished bool
	var result strings.Builder
	for line := range strings.Lines(string(text)) {
		finished = finished || strings.HasPrefix(line, "Run finished")
		if !finished || !strings.Contains(line, " - Takes(s)") {
			continue
		}
		fields := strings.Fields(strings.ReplaceAll(line, ",", ""))
		fmt.Fprintf(&result, "%s:%s:%s:%s:%s ", strings.Replace(fields[0], "READ_MODIFY_WRITE", "RMW", 1), at(fields, 5), at(fields, 7), at(fields, 15), at(fields, 21))
	}
	return result.String()
}

// inserted returns the count of the first INSERT of a summary, or 0.
func inserted(summaryLine string) int64 {
	if match := insertCount.FindStringSubmatch(summaryLine); match != nil {
		return integer(match[1])
	}
	return 0
}

// operationErrors returns the three most frequent error lines of a go-ycsb run with their counts, as
// _COUNT_LINE| with each space written as an underscore.
func operationErrors(path string) string {
	text, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	counts := map[string]int{}
	for line := range strings.Lines(string(text)) {
		if line = strings.TrimSuffix(line, "\n"); strings.HasPrefix(line, "operation err") {
			counts[line[:min(len(line), 120)]]++
		}
	}
	lines := make([]string, 0, len(counts))
	for line := range counts {
		lines = append(lines, line)
	}
	slices.SortFunc(lines, func(a, b string) int { return cmp.Or(counts[b]-counts[a], strings.Compare(b, a)) })
	var result strings.Builder
	for _, line := range lines[:min(len(lines), 3)] {
		counted := fmt.Sprintf("%7d %s", counts[line], line)
		for strings.Contains(counted, "  ") {
			counted = strings.ReplaceAll(counted, "  ", " ")
		}
		result.WriteString(counted + "|")
	}
	return strings.ReplaceAll(result.String(), " ", "_")
}

// report says that a run printed no summary, with the end of its output, when its summary is empty.
func (runner *workloadRunner) report(summaryLine, path, name string) {
	if summaryLine != "" {
		return
	}
	text, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	runner.say(fmt.Sprintf("E %s:%s The run printed no summary, and its last output is: %s", runner.tag, name, bytes.ReplaceAll(text[max(0, len(text)-400):], []byte("\n"), []byte(" "))))
}

func (runner *workloadRunner) loadPhase(store string) {
	out, began := runner.out+"/"+store+".load.txt", time.Now()
	ycsb(out, 3000*time.Second, slices.Concat([]string{"load", runner.database, "-P", workloads + "/workloada"}, runner.properties, runner.base, []string{"-p", "recordcount=" + records, "--threads", "64"})...)
	line := summary(out)
	runner.say(fmt.Sprintf("L %s:%s secs=%d %s", runner.tag, store, int(time.Since(began).Seconds()), line))
	runner.report(line, out, store+" load")
	if failures := operationErrors(out); failures != "" {
		runner.say("X " + runner.tag + ":" + store + " load " + failures)
	}
}

func (runner *workloadRunner) runWorkload(store, workload string, threads int, round string) {
	out := fmt.Sprintf("%s/%s.%s.%d.%s.txt", runner.out, store, workload, threads, round)
	loadGenerator, server := cpu(), runner.statisticsLine()
	ycsb(out, time.Duration(integer(seconds))*time.Second, slices.Concat([]string{"run", runner.database, "-P", workloads + "/workload" + workload}, runner.properties, runner.base,
		[]string{"-p", "recordcount=" + strconv.FormatInt(runner.recordCount, 10), "-p", "operationcount=2000000000", "--threads", strconv.Itoa(threads)})...)
	loadGeneratorAfter, serverAfter, line := cpu(), runner.statisticsLine(), summary(out)
	runner.recordCount += inserted(line)
	// A reading of the server's statistics that failed leaves its percentages empty.
	var serverUse string
	if before, after := cpuField.FindStringSubmatch(server), cpuField.FindStringSubmatch(serverAfter); before != nil && after != nil {
		var first, second [3]int64
		for i := range first {
			first[i], second[i] = integer(before[i+1]), integer(after[i+1])
		}
		serverUse = percentages(first, second)
	}
	name := fmt.Sprintf("%s %s t%d", store, workload, threads)
	runner.say(fmt.Sprintf("R %s:%s %s %s lg=%s sv=%s", runner.tag, name, round, line, percentages(loadGenerator, loadGeneratorAfter), serverUse))
	runner.report(line, out, name)
	if failures := operationErrors(out); failures != "" {
		runner.say("X " + runner.tag + ":" + name + " " + round + " " + failures)
	}
	if err := os.Remove(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}

// fetch returns the body of a URL, and an error for a status of 400 or above along with the body.
func fetch(url string, limit time.Duration) ([]byte, error) {
	response, err := (&http.Client{Timeout: limit}).Get(url)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err == nil && response.StatusCode >= 400 {
		err = fmt.Errorf("%s: %s", url, response.Status)
	}
	return body, err
}

// download writes a URL's body to path, and leaves path as it was when the request fails.
func download(url, path string, limit time.Duration) error {
	body, err := fetch(url, limit)
	if err != nil {
		return err
	}
	return os.WriteFile(path, body, 0o644)
}

func controlURL(address string) string {
	return "http://" + address + ":8000"
}

func actionURL(address string, action ...string) string {
	return controlURL(address) + "/do?a=" + strings.Join(action, "&a=")
}

func fileURL(address, name string) string {
	return controlURL(address) + "/file?name=" + name
}

// sayOutput runs a command and says each line of its standard output that starts with keep, after prefix, as it
// arrives. withStandardError adds its standard error, which otherwise goes to this process's.
func (runner *workloadRunner) sayOutput(process *exec.Cmd, prefix, keep string, withStandardError bool) {
	reader, writer := io.Pipe()
	process.Stdout, process.Stderr = writer, os.Stderr
	if withStandardError {
		process.Stderr = writer
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		lines := bufio.NewScanner(reader)
		for lines.Scan() {
			if strings.HasPrefix(lines.Text(), keep) {
				runner.say(prefix + strings.Trim(lines.Text(), " \t"))
			}
		}
		_, _ = io.Copy(io.Discard, reader)
	}()
	if err := process.Run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	writer.Close()
	<-done
}

func dataSize() string {
	size, _, _ := strings.Cut(reportedOutput("du", "-sb", data), "\t")
	return size
}

func statisticsLine() string {
	ticks := cpu()
	line := fmt.Sprintf("du=%s cpu=%d/%d/%d ", dataSize(), ticks[0], ticks[1], ticks[2])
	// Only a server instance has the table.
	table, _ := exec.Command("nft", "list", "counters", "table", "inet", "bench").Output()
	var counter string
	for row := range strings.Lines(string(table)) {
		fields := strings.Fields(row)
		if strings.Contains(row, "counter") {
			counter = at(fields, 1)
		}
		if strings.Contains(row, "packets") {
			line += counter + "=" + at(fields, 1) + "/" + at(fields, 3) + " "
		}
	}
	return line
}
