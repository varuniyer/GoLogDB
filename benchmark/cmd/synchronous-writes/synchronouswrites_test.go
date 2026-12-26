package main

import (
	"testing"
	"time"

	"GoLogDB/benchmark/internal/testserver"
	"GoLogDB/client"
)

func TestPutForCountsEveryAcknowledgedPut(t *testing.T) {
	address := testserver.Start(t)
	dial := func() (*client.Client, error) {
		return client.Dialer{}.Dial(address, "ycsb", testserver.ProjectPassword)
	}
	outcome, err := putFor(dial, 3, time.Now().Add(time.Second))
	if err != nil || outcome.operations == 0 || outcome.errors != 0 || outcome.medianLatency > outcome.latency99thPercentile {
		t.Fatalf("putFor = %+v %v", outcome, err)
	}
	connection, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if entry, found, err := connection.Get([]byte("k2-0")); err != nil || !found || len(entry.Value) != len(value) {
		t.Fatalf("the key of the third connection holds %v %d %v", found, len(entry.Value), err)
	}
}
