// syncwrites puts 100-byte values from several connections for a fixed time and prints the rate and the latencies
// of each connection count, so one run measures a primary that waits for a follower beside one that does not.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"gologdb/benchmark/client"
)

var value = make([]byte, 100)

// result is the outcome of one run.
type result struct {
	operations int
	seconds    float64
	p50, p99   time.Duration
	errors     int
}

// putFor sends puts from connections until stop, each to one of 50 keys of its own, and returns the run's result.
func putFor(dial func() (*client.Conn, error), connections int, stop time.Time) (result, error) {
	conns := make([]*client.Conn, connections)
	for i := range conns {
		c, err := dial()
		if err != nil {
			return result{}, err
		}
		defer c.Close()
		conns[i] = c
	}
	var mutex sync.Mutex
	var wait sync.WaitGroup
	var latencies []time.Duration
	failed := 0
	start := time.Now()
	for i, c := range conns {
		wait.Add(1)
		go func() {
			defer wait.Done()
			var ownLatencies []time.Duration
			errs := 0
			for n := 0; time.Now().Before(stop); n++ {
				t0 := time.Now()
				if err := c.Put(fmt.Appendf(nil, "k%d-%d", i, n%50), value); err != nil {
					errs++
					continue
				}
				ownLatencies = append(ownLatencies, time.Since(t0))
			}
			mutex.Lock()
			latencies, failed = append(latencies, ownLatencies...), failed+errs
			mutex.Unlock()
		}()
	}
	wait.Wait()
	elapsed := time.Since(start).Seconds()
	slices.Sort(latencies)
	if len(latencies) == 0 {
		return result{seconds: elapsed, errors: failed}, nil
	}
	return result{len(latencies), elapsed, latencies[len(latencies)/2], latencies[len(latencies)*99/100], failed}, nil
}

func main() {
	address := flag.String("address", "127.0.0.1:7001", "This sets the address of the gologdb server.")
	certificateAuthorityFile := flag.String("certificate-authority-file", "", "This names the PEM file of the certificate authority that signed the server's certificate.")
	passwordFile := flag.String("password-file", "", "This names the file that holds the password of the project ycsb.")
	counts := flag.String("connections", "1,64,256", "This lists the connection counts of the runs.")
	seconds := flag.Int("seconds", 10, "This sets the seconds of each run.")
	label := flag.String("label", "", "This names the run in each output line.")
	flag.Parse()
	password, err := os.ReadFile(*passwordFile)
	if err != nil {
		log.Fatal(err)
	}
	cfg, err := client.TLSConfig(*certificateAuthorityFile)
	if *certificateAuthorityFile == "" {
		cfg, err = nil, nil
	}
	if err != nil {
		log.Fatal(err)
	}
	dial := func() (*client.Conn, error) { return client.Dial(*address, cfg, "ycsb", string(password)) }
	for _, field := range strings.Split(*counts, ",") {
		var n int
		fmt.Sscan(field, &n)
		r, err := putFor(dial, n, time.Now().Add(time.Duration(*seconds)*time.Second))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("S %s connections=%d ops=%d secs=%.1f ops_s=%.0f p50us=%d p99us=%d errors=%d\n", *label, n, r.operations, r.seconds,
			float64(r.operations)/r.seconds, r.p50.Microseconds(), r.p99.Microseconds(), r.errors)
	}
}
