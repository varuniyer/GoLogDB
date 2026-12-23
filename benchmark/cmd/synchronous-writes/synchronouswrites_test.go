package main

import (
	"testing"
	"time"

	"GoLogDB/benchmark/client"
	"GoLogDB/benchmark/internal/testserver"
)

func TestPutForCountsEveryAcknowledgedPut(t *testing.T) {
	address := testserver.Start(t)
	dial := func() (*client.Connection, error) {
		return client.Dial(address, nil, "ycsb", testserver.ProjectPassword)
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
	if found, _, readValue, _, err := connection.Get([]byte("k2-0"), 0, 0); err != nil || !found || len(readValue) != len(value) {
		t.Fatalf("the key of the third connection holds %v %d %v", found, len(readValue), err)
	}
}
