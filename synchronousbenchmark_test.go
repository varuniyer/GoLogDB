package main

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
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

// putFor sends puts of value from connections until stop, and returns each put's latency and when it started.
func putFor(t *testing.T, address string, connections int, value string, stop time.Time) (latencies []time.Duration, starts []time.Time) {
	var mutex sync.Mutex
	var wait sync.WaitGroup
	for i := range connections {
		client := login(t, address, nil, "one", "one password")
		wait.Add(1)
		go func() {
			defer wait.Done()
			var ownLatencies []time.Duration
			var began []time.Time
			for n := 0; time.Now().Before(stop); n++ {
				start := time.Now()
				reply, err := client.call(putRequest(fmt.Sprint("k", i, "-", n%50), value))
				if err != nil || reply[0] != statusOK {
					t.Error(reply, err)
					return
				}
				ownLatencies, began = append(ownLatencies, time.Since(start)), append(began, start)
			}
			mutex.Lock()
			latencies, starts = append(latencies, ownLatencies...), append(starts, began...)
			mutex.Unlock()
		}()
	}
	wait.Wait()
	return latencies, starts
}

func percentile(sorted []time.Duration, percent int) time.Duration {
	return sorted[len(sorted)*percent/100]
}

// TestMeasureSynchronousWrites prints the rate and latency of 100-byte puts for a primary without replicas and for
// one with a synchronous replica, and then the latency of writes around one checkpoint. The directory that TMPDIR
// names holds both stores. It runs only when GOLOGDB_MEASURE is set.
func TestMeasureSynchronousWrites(t *testing.T) {
	if os.Getenv("GOLOGDB_MEASURE") == "" {
		t.Skip("set GOLOGDB_MEASURE to run the measurements")
	}
	for _, synchronous := range []bool{false, true} {
		for _, connections := range []int{1, 64, 256} {
			_, address := startMeasured(t, synchronous)
			latencies, _ := putFor(t, address, connections, string(make([]byte, 100)), time.Now().Add(3*time.Second))
			slices.Sort(latencies)
			fmt.Printf("RESULT synchronous=%v connections=%d rate=%.0f/s p50=%v p99=%v\n", synchronous, connections, float64(len(latencies))/3, percentile(latencies, 50), percentile(latencies, 99))
		}
	}
	for _, synchronous := range []bool{false, true} {
		runningServer, address := startMeasured(t, synchronous)
		client := login(t, address, nil, "one", "one password")
		for i := range 256 {
			client.must(t, statusOK, putRequest(fmt.Sprint("live", i), string(make([]byte, 256<<10))))
		}
		var checkpointEnd atomic.Int64
		var checkpointStart atomic.Int64
		go func() {
			time.Sleep(time.Second)
			checkpointStart.Store(time.Now().UnixNano())
			if err := runningServer.store.Checkpoint(); err != nil {
				t.Error(err)
			}
			checkpointEnd.Store(time.Now().UnixNano())
		}()
		latencies, starts := putFor(t, address, 8, string(make([]byte, 1000)), time.Now().Add(20*time.Second))
		var during []time.Duration
		for i, start := range starts {
			if n := start.UnixNano(); n <= checkpointEnd.Load() && n+latencies[i].Nanoseconds() >= checkpointStart.Load() {
				during = append(during, latencies[i])
			}
		}
		slices.Sort(during)
		slices.Sort(latencies)
		fmt.Printf("RESULT checkpoint synchronous=%v took=%v writes-overlapping=%d p99-overlapping=%v max-overlapping=%v max-all=%v\n", synchronous,
			time.Duration(checkpointEnd.Load()-checkpointStart.Load()), len(during), percentile(during, 99), during[len(during)-1], latencies[len(latencies)-1])
	}
}
