// tier2 loads 500,000 records of 1 KB under the keys tenant/<n>/item/<id> and measures each operation of gologdb
// beside the same task on gologdb's plain operations and in PostgreSQL. Each line holds the rate, the latencies,
// and the bytes that a client sent and received for each operation.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"gologdb/benchmark/client"
)

var tenants = 100

const (
	itemsPerTenant = 5000
	valueSize      = 1000
	leaseKeys      = 10000
	scratchKeys    = 100000
)

func itemKey(tenant, item int) string { return fmt.Sprintf("tenant/%03d/item/%05d", tenant, item) }
func tenantPrefix(tenant int) string  { return fmt.Sprintf("tenant/%03d/item/", tenant) }
func counterKey(tenant int) string    { return fmt.Sprintf("counter/%03d", tenant) }
func leaseKey(i int) string           { return fmt.Sprintf("lease/%05d", i) }
func scratchKey(i int) string         { return fmt.Sprintf("scratch/item/%06d", i) }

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

// worker is one thread of a run.
type worker struct {
	rng         *rand.Rand
	g           *client.Conn
	p           *pgx.Conn
	ctx         context.Context
	held        map[string]uint64
	owner       []byte
	scratchNext *atomic.Int64
}

var errDone = fmt.Errorf("the case has no more work")

// testCase is one operation done one way. Its setup runs once before the threads start, and its begin runs on
// each thread before the timed loop.
type testCase struct {
	name, way string
	setup     func(env *env) error
	begin     func(w *worker) error
	op        func(w *worker) error
}

type env struct {
	addr, password, dsn string
	tls                 *tls.Config
	counts              client.Counts
	pgCounts            client.Counts
	secs                time.Duration
	scratchNext         atomic.Int64
	ctl                 string
}

func (e *env) dialGologdb() *client.Conn {
	c, err := client.DialCounting(e.addr, e.tls, "ycsb", e.password, &e.counts)
	if err != nil {
		log.Fatal(err)
	}
	return c
}

func (e *env) dialPG(ctx context.Context) *pgx.Conn {
	cfg, err := pgx.ParseConfig(e.dsn)
	if err != nil {
		log.Fatal(err)
	}
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return client.CountConn(c, &e.pgCounts), nil
	}
	cfg.ConnectTimeout = 30 * time.Second
	c, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	return c
}

func randomItem(w *worker) string { return itemKey(w.rng.IntN(tenants), w.rng.IntN(itemsPerTenant)) }

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "This sets the address of the gologdb server.")
	ca := flag.String("ca", "", "This names the PEM file of the certificate authority that signed the server's certificate.")
	passwordFile := flag.String("password-file", "", "This names the file that holds the password of the project ycsb.")
	dsn := flag.String("dsn", "", "This sets the connection string of the PostgreSQL server.")
	mode := flag.String("mode", "run", "This sets the mode, load or run.")
	store := flag.String("store", "gologdb", "This names the store that load fills, gologdb or pg.")
	secs := flag.Int("secs", 15, "This sets the seconds of each timed run.")
	threads := flag.String("threads", "1,64", "This lists the thread counts of the runs.")
	flag.IntVar(&tenants, "tenants", 100, "This sets the number of tenants, each of 5,000 items.")
	ctl := flag.String("ctl", "", "This names the control endpoint of the server instance, whose network counters give the wire bytes.")
	ways := flag.String("ways", "", "This lists the ways to run, from tier2, plain, and pg, and runs every way when it is empty.")
	only := flag.String("cases", "", "This lists the case names to run, and runs every case when it is empty.")
	flag.Parse()
	e := &env{addr: *addr, dsn: *dsn, secs: time.Duration(*secs) * time.Second, ctl: *ctl}
	if *passwordFile != "" {
		b, err := os.ReadFile(*passwordFile)
		if err != nil {
			log.Fatal(err)
		}
		e.password = string(b)
	}
	var err error
	if *ca != "" {
		if e.tls, err = client.TLSConfig(*ca); err != nil {
			log.Fatal(err)
		}
	}
	if *mode == "load" {
		if *store == "pg" {
			loadPG(e)
		} else {
			loadGologdb(e)
		}
		return
	}
	for _, c := range cases() {
		if *only != "" && !slices.Contains(strings.Split(*only, ","), c.name) {
			continue
		}
		if *ways != "" && !slices.Contains(strings.Split(*ways, ","), c.way) {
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
func runCase(e *env, c testCase, threads int) int {
	if c.setup != nil {
		if err := c.setup(e); err != nil {
			log.Fatalf("%s %s: %v", c.name, c.way, err)
		}
	}
	ctx := context.Background()
	ws := make([]*worker, threads)
	isPG := c.way == "pg"
	for i := range ws {
		w := &worker{rng: rand.New(rand.NewPCG(uint64(i)+1, 99)), ctx: ctx, held: map[string]uint64{}, owner: fmt.Appendf(nil, "worker-%d", i), scratchNext: &e.scratchNext}
		if isPG {
			w.p = e.dialPG(ctx)
		} else {
			w.g = e.dialGologdb()
		}
		ws[i] = w
		if c.begin != nil {
			if err := c.begin(w); err != nil {
				log.Fatalf("%s %s begin: %v", c.name, c.way, err)
			}
		}
	}
	for i := 0; i < 200; i++ {
		_ = c.op(ws[i%threads])
	}
	sent0, recv0 := e.bytes(isPG)
	if e.ctl != "" {
		e.ctlCall("netreset")
	}
	lat := make([][]int64, threads)
	errs := make([]int, threads)
	var wg sync.WaitGroup
	stop := time.Now().Add(e.secs)
	start := time.Now()
	for i, w := range ws {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stop) {
				t0 := time.Now()
				err := c.op(w)
				if err == errDone {
					return
				}
				if err != nil {
					errs[i]++
					if errs[i] == 1 {
						fmt.Fprintf(os.Stderr, "E %s %s error: %v\n", c.name, c.way, err)
					}
					continue
				}
				lat[i] = append(lat[i], int64(time.Since(t0)/time.Microsecond))
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	sent1, recv1 := e.bytes(isPG)
	wireIn, wireOut := e.netStat()
	var all []int64
	nerr := 0
	for i := range lat {
		all = append(all, lat[i]...)
		nerr += errs[i]
	}
	slices.Sort(all)
	n := len(all)
	if n == 0 {
		fmt.Printf("T %s %s t%d ops=0 errors=%d\n", c.name, c.way, threads, nerr)
		return nerr + 1
	}
	// The warm-up operations run before the counters are read, so the counters hold the timed loop's bytes alone.
	fmt.Printf("T %s %s t%d ops=%d secs=%.1f ops_s=%.0f p50us=%d p99us=%d sent=%.0f received=%.0f wire_in=%.0f wire_out=%.0f errors=%d\n", c.name, c.way, threads,
		n, elapsed, float64(n)/elapsed, all[n/2], all[n*99/100], float64(sent1-sent0)/float64(n), float64(recv1-recv0)/float64(n),
		float64(wireIn)/float64(n), float64(wireOut)/float64(n), nerr)
	for _, w := range ws {
		if w.g != nil {
			w.g.Close()
		}
		if w.p != nil {
			w.p.Close(ctx)
		}
	}
	return nerr
}

func loadGologdb(e *env) {
	var next atomic.Int64
	total := int64(tenants * itemsPerTenant)
	var wg sync.WaitGroup
	t0 := time.Now()
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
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
	wg.Wait()
	fmt.Printf("L gologdb records=%d secs=%.0f\n", total, time.Since(t0).Seconds())
}

func loadPG(e *env) {
	ctx := context.Background()
	c := e.dialPG(ctx)
	defer c.Close(ctx)
	tx, err := c.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range []string{
		`SET LOCAL lock_timeout = '5s'`,
		`DROP TABLE IF EXISTS kv, counters, leases`,
		`CREATE TABLE kv (key text COLLATE "C" PRIMARY KEY, value bytea NOT NULL, version bigint NOT NULL)`,
		`CREATE TABLE counters (key text PRIMARY KEY, n bigint NOT NULL)`,
		`CREATE TABLE leases (key text PRIMARY KEY, owner text NOT NULL, expiry bigint NOT NULL)`,
	} {
		if _, err := tx.Exec(ctx, s); err != nil {
			log.Fatal(err)
		}
	}
	for i := 0; i < leaseKeys; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO leases VALUES ($1, '', 0)`, leaseKey(i)); err != nil {
			log.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
	t0 := time.Now()
	n := 0
	_, err = c.CopyFrom(ctx, pgx.Identifier{"kv"}, []string{"key", "value", "version"}, pgx.CopyFromFunc(func() ([]any, error) {
		if n >= tenants*itemsPerTenant {
			return nil, nil
		}
		row := []any{itemKey(n/itemsPerTenant, n%itemsPerTenant), value, int64(1)}
		n++
		return row, nil
	}))
	if err != nil {
		log.Fatal(err)
	}
	for t := 0; t < tenants; t++ {
		if _, err := c.Exec(ctx, `INSERT INTO counters VALUES ($1, 0)`, counterKey(t)); err != nil {
			log.Fatal(err)
		}
	}
	if _, err := c.Exec(ctx, `ANALYZE`); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("L pg records=%d secs=%.0f\n", n, time.Since(t0).Seconds())
}

// netStat returns the bytes that the server instance's counters hold for packets into and out of the stores' ports.
func (e *env) netStat() (in, out int64) {
	if e.ctl == "" {
		return 0, 0
	}
	line := e.ctlCall("stat")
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

func (e *env) ctlCall(action string) string {
	resp, err := http.Get(e.ctl + "/do?a=" + action)
	if err != nil {
		log.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

// bytes returns the bytes that the connections of PostgreSQL or of gologdb sent and received.
func (e *env) bytes(isPG bool) (sent, received int64) {
	if isPG {
		return e.pgCounts.Sent.Load(), e.pgCounts.Received.Load()
	}
	return e.counts.Sent.Load(), e.counts.Received.Load()
}
