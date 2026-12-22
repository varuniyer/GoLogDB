// synchronous-writes puts 100-byte values from several connections for a fixed time and prints the rate and the latencies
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
	operations                           int
	seconds                              float64
	medianLatency, latency99thPercentile time.Duration
	errors                               int
}

// putFor sends puts from connections until stop, each to one of 50 keys of its own, and returns the run's result.
func putFor(dial func() (*client.Connection, error), connections int, stop time.Time) (result, error) {
	conns := make([]*client.Connection, connections)
	for i := range conns {
		connection, err := dial()
		if err != nil {
			return result{}, err
		}
		defer connection.Close()
		conns[i] = connection
	}
	var mutex sync.Mutex
	var wait sync.WaitGroup
	var latencies []time.Duration
	failed := 0
	start := time.Now()
	for i, connection := range conns {
		wait.Add(1)
		go func() {
			defer wait.Done()
			var ownLatencies []time.Duration
			errorCount := 0
			for n := 0; time.Now().Before(stop); n++ {
				started := time.Now()
				if err := connection.Put(fmt.Appendf(nil, "k%d-%d", i, n%50), value); err != nil {
					errorCount++
					continue
				}
				ownLatencies = append(ownLatencies, time.Since(started))
			}
			mutex.Lock()
			latencies, failed = append(latencies, ownLatencies...), failed+errorCount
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
	tlsConfiguration, err := client.TLSConfiguration(*certificateAuthorityFile)
	if *certificateAuthorityFile == "" {
		tlsConfiguration, err = nil, nil
	}
	if err != nil {
		log.Fatal(err)
	}
	dial := func() (*client.Connection, error) {
		return client.Dial(*address, tlsConfiguration, "ycsb", string(password))
	}
	for _, field := range strings.Split(*counts, ",") {
		var n int
		fmt.Sscan(field, &n)
		outcome, err := putFor(dial, n, time.Now().Add(time.Duration(*seconds)*time.Second))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("S %s connections=%d ops=%d secs=%.1f ops_s=%.0f p50us=%d p99us=%d errors=%d\n", *label, n, outcome.operations, outcome.seconds,
			float64(outcome.operations)/outcome.seconds, outcome.medianLatency.Microseconds(), outcome.latency99thPercentile.Microseconds(), outcome.errors)
	}
}
