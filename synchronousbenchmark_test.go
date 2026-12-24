package main

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
)

// startMeasured serves a primary whose store lives under TMPDIR, with a synchronous replica on another directory
// when synchronous is set, and returns once a write is acknowledged.
func startMeasured(t *testing.T, synchronous bool) (*server, string) {
	runningServer, address := startPrimary(t, nil, func(serverLimits *limits) { serverLimits.synchronousTimeout = time.Minute })
	client := newProject(t, address, nil, "one")
	if synchronous {
		runningServer.waitForReplicas(1)
		startReplicaOf(t, t.TempDir(), address, "", true)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if reply, _ := client.call(putRequest("ready", "1")); len(reply) > 0 && reply[0] == statusOK {
			return runningServer, address
		} else if time.Now().After(deadline) {
			t.Fatalf("the primary answered %v for twenty seconds", reply)
		}
	}
}

// putFor sends puts of value from connections until stop and returns each put's latency.
func putFor(t *testing.T, address string, connections int, value string, stop time.Time) (latencies []time.Duration) {
	var mutex sync.Mutex
	var wait sync.WaitGroup
	for i := range connections {
		client := login(t, address, nil, "one", "one password")
		wait.Add(1)
		go func() {
			defer wait.Done()
			var ownLatencies []time.Duration
			for n := 0; time.Now().Before(stop); n++ {
				start := time.Now()
				reply, err := client.call(putRequest(fmt.Sprint("k", i, "-", n%50), value))
				if err != nil || reply[0] != statusOK {
					t.Error(reply, err)
					return
				}
				ownLatencies = append(ownLatencies, time.Since(start))
			}
			mutex.Lock()
			latencies = append(latencies, ownLatencies...)
			mutex.Unlock()
		}()
	}
	wait.Wait()
	return latencies
}

func percentile(sorted []time.Duration, percent int) time.Duration {
	return sorted[len(sorted)*percent/100]
}

// TestMeasureSynchronousWrites prints the rate and latency of 100-byte puts for a primary without replicas and for
// one with a synchronous replica. The directory that TMPDIR names holds both stores. It runs only when GOLOGDB_MEASURE is set.
func TestMeasureSynchronousWrites(t *testing.T) {
	if os.Getenv("GOLOGDB_MEASURE") == "" {
		t.Skip("set GOLOGDB_MEASURE to run the measurements")
	}
	for _, synchronous := range []bool{false, true} {
		for _, connections := range []int{1, 64, 256} {
			_, address := startMeasured(t, synchronous)
			latencies := putFor(t, address, connections, string(make([]byte, 100)), time.Now().Add(3*time.Second))
			slices.Sort(latencies)
			fmt.Printf("RESULT synchronous=%v connections=%d rate=%.0f/s p50=%v p99=%v\n", synchronous, connections, float64(len(latencies))/3, percentile(latencies, 50), percentile(latencies, 99))
		}
	}
}
