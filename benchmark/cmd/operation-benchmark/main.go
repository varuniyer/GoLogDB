// operation-benchmark loads 500,000 records of 1 KB under the keys tenant/<n>/item/<id> and measures each operation of gologdb
// beside the same task on gologdb's plain operations. Each line holds the rate, the latencies, and the bytes
// that a client sent and received for each operation.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gologdb/benchmark/client"
)

var tenants = 100

const (
	itemsPerTenant    = 5000
	valueSize         = 1000
	leaseKeys         = 10000
	temporaryKeyCount = 100000
)

func itemKey(tenant, item int) string { return fmt.Sprintf("tenant/%03d/item/%05d", tenant, item) }
func tenantPrefix(tenant int) string  { return fmt.Sprintf("tenant/%03d/item/", tenant) }
func counterKey(tenant int) string    { return fmt.Sprintf("counter/%03d", tenant) }
func leaseKey(i int) string           { return fmt.Sprintf("lease/%05d", i) }
func temporaryKey(i int) string       { return fmt.Sprintf("temporary/item/%06d", i) }

// upperBound is the smallest text above every text that starts with prefix, whose last byte is below 0xff.
func upperBound(prefix string) string {
	return prefix[:len(prefix)-1] + string(prefix[len(prefix)-1]+1)
}

var value = func() []byte {
	b := make([]byte, valueSize)
	r := rand.New(rand.NewPCG(1, 2))
	for i := range b {
		b[i] = byte('a' + r.IntN(26))
	}
	return b
}()

// benchmarkThread is one thread of a run.
type benchmarkThread struct {
	random           *rand.Rand
	g                *client.Connection
	ctx              context.Context
	versionsOfKeys   map[string]uint64
	owner            []byte
	nextTemporaryKey *atomic.Int64
	since            uint64
}

var errDone = fmt.Errorf("the case has no more work")

// testCase is one operation done in one variant. Its setup runs once before the threads start, and its begin runs on
// each thread before the timed loop.
type testCase struct {
	name, variant string
	setup         func(run *benchmarkRun) error
	begin         func(w *benchmarkThread) error
	operation     func(w *benchmarkThread) error
}

type benchmarkRun struct {
	address, password string
	tls               *tls.Config
	counts            client.Counts
	runDuration       time.Duration
	nextTemporaryKey  atomic.Int64
	controlAddress    string
}

func (e *benchmarkRun) dialGologdb() *client.Connection {
	c, err := client.DialCountingBytes(e.address, e.tls, "ycsb", e.password, &e.counts)
	if err != nil {
		log.Fatal(err)
	}
	return c
}

func randomItem(w *benchmarkThread) string {
	return itemKey(w.random.IntN(tenants), w.random.IntN(itemsPerTenant))
}

func main() {
	address := flag.String("address", "127.0.0.1:7001", "This sets the address of the gologdb server.")
	certificateAuthorityFile := flag.String("certificate-authority-file", "", "This names the PEM file of the certificate authority that signed the server's certificate.")
	passwordFile := flag.String("password-file", "", "This names the file that holds the password of the project ycsb.")
	mode := flag.String("mode", "run", "This sets the mode, load or run.")
	seconds := flag.Int("seconds", 15, "This sets the seconds of each timed run.")
	threads := flag.String("threads", "1,64", "This lists the thread counts of the runs.")
	flag.IntVar(&tenants, "tenants", 100, "This sets the number of tenants, each of 5,000 items.")
	controlAddress := flag.String("control-address", "", "This names the control endpoint of the server instance, whose network counters give the wire bytes.")
	variants := flag.String("variants", "", "This lists the variants to run, from extended and plain, and runs every variant when it is empty.")
	only := flag.String("cases", "", "This lists the case names to run, and runs every case when it is empty.")
	flag.Parse()
	e := &benchmarkRun{address: *address, runDuration: time.Duration(*seconds) * time.Second, controlAddress: *controlAddress}
	if *passwordFile != "" {
		b, err := os.ReadFile(*passwordFile)
		if err != nil {
			log.Fatal(err)
		}
		e.password = string(b)
	}
	var err error
	if *certificateAuthorityFile != "" {
		if e.tls, err = client.TLSConfiguration(*certificateAuthorityFile); err != nil {
			log.Fatal(err)
		}
	}
	if *mode == "load" {
		loadGologdb(e)
		return
	}
	for _, c := range cases() {
		if *only != "" && !slices.Contains(strings.Split(*only, ","), c.name) {
			continue
		}
		if *variants != "" && !slices.Contains(strings.Split(*variants, ","), c.variant) {
			continue
		}
		for _, t := range strings.Split(*threads, ",") {
			var n int
			fmt.Sscan(t, &n)
			runCase(e, c, n)
		}
	}
}

// runCase runs one case for one thread count, prints its line, and returns the number of operations that failed.
func runCase(e *benchmarkRun, c testCase, threads int) int {
	if c.setup != nil {
		if err := c.setup(e); err != nil {
			log.Fatalf("%s %s: %v", c.name, c.variant, err)
		}
	}
	ctx := context.Background()
	benchmarkThreads := make([]*benchmarkThread, threads)
	for i := range benchmarkThreads {
		w := &benchmarkThread{random: rand.New(rand.NewPCG(uint64(i)+1, 99)), ctx: ctx, versionsOfKeys: map[string]uint64{}, owner: fmt.Appendf(nil, "worker-%d", i), nextTemporaryKey: &e.nextTemporaryKey}
		w.g = e.dialGologdb()
		benchmarkThreads[i] = w
		if c.begin != nil {
			if err := c.begin(w); err != nil {
				log.Fatalf("%s %s begin: %v", c.name, c.variant, err)
			}
		}
	}
	for i := 0; i < 200; i++ {
		_ = c.operation(benchmarkThreads[i%threads])
	}
	sentBefore, receivedBefore := e.bytes()
	if e.controlAddress != "" {
		e.callControlEndpoint("netreset")
	}
	latencies := make([][]int64, threads)
	errorCounts := make([]int, threads)
	var threadsDone sync.WaitGroup
	stop := time.Now().Add(e.runDuration)
	start := time.Now()
	for i, w := range benchmarkThreads {
		threadsDone.Add(1)
		go func() {
			defer threadsDone.Done()
			for time.Now().Before(stop) {
				started := time.Now()
				err := c.operation(w)
				if err == errDone {
					return
				}
				if err != nil {
					errorCounts[i]++
					if errorCounts[i] == 1 {
						fmt.Fprintf(os.Stderr, "E %s %s error: %v\n", c.name, c.variant, err)
					}
					continue
				}
				latencies[i] = append(latencies[i], int64(time.Since(started)/time.Microsecond))
			}
		}()
	}
	threadsDone.Wait()
	elapsed := time.Since(start).Seconds()
	sentAfter, receivedAfter := e.bytes()
	wireIn, wireOut := e.networkCounters()
	var all []int64
	errorCount := 0
	for i := range latencies {
		all = append(all, latencies[i]...)
		errorCount += errorCounts[i]
	}
	slices.Sort(all)
	n := len(all)
	if n == 0 {
		fmt.Printf("T %s %s t%d ops=0 errors=%d\n", c.name, c.variant, threads, errorCount)
		return errorCount + 1
	}
	// The warm-up operations run before the counters are read, so the counters hold the timed loop's bytes alone.
	fmt.Printf("T %s %s t%d ops=%d secs=%.1f ops_s=%.0f p50us=%d p99us=%d sent=%.0f received=%.0f wire_in=%.0f wire_out=%.0f errors=%d\n", c.name, c.variant, threads,
		n, elapsed, float64(n)/elapsed, all[n/2], all[n*99/100], float64(sentAfter-sentBefore)/float64(n), float64(receivedAfter-receivedBefore)/float64(n),
		float64(wireIn)/float64(n), float64(wireOut)/float64(n), errorCount)
	for _, w := range benchmarkThreads {
		w.g.Close()
	}
	return errorCount
}

func loadGologdb(e *benchmarkRun) {
	var next atomic.Int64
	total := int64(tenants * itemsPerTenant)
	var threadsDone sync.WaitGroup
	started := time.Now()
	for i := 0; i < 64; i++ {
		threadsDone.Add(1)
		go func() {
			defer threadsDone.Done()
			c := e.dialGologdb()
			defer c.Close()
			for {
				n := next.Add(1) - 1
				if n >= total {
					return
				}
				if err := c.Put([]byte(itemKey(int(n)/itemsPerTenant, int(n)%itemsPerTenant)), value); err != nil {
					log.Fatal(err)
				}
			}
		}()
	}
	threadsDone.Wait()
	fmt.Printf("L gologdb records=%d secs=%.0f\n", total, time.Since(started).Seconds())
}

// networkCounters returns the bytes that the server instance's counters hold for packets into and out of the stores' ports.
func (e *benchmarkRun) networkCounters() (in, out int64) {
	if e.controlAddress == "" {
		return 0, 0
	}
	line := e.callControlEndpoint("counters")
	for _, m := range wireCounter.FindAllStringSubmatch(line, -1) {
		n, _ := strconv.ParseInt(m[3], 10, 64)
		if m[1] == "cin" {
			in = n
		} else {
			out = n
		}
	}
	return in, out
}

var wireCounter = regexp.MustCompile(`(cin|cout)=(\d+)/(\d+)`)

func (e *benchmarkRun) callControlEndpoint(action string) string {
	response, err := http.Get(e.controlAddress + "/do?a=" + action)
	if err != nil {
		log.Fatal(err)
	}
	defer response.Body.Close()
	b, _ := io.ReadAll(response.Body)
	return string(b)
}

// bytes returns the bytes that the connections of gologdb sent and received.
func (e *benchmarkRun) bytes() (sent, received int64) {
	return e.counts.Sent.Load(), e.counts.Received.Load()
}
