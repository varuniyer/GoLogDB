package main

import (
	"testing"
	"time"

	"gologdb/benchmark/client"
	"gologdb/benchmark/internal/testserver"
)

func TestPutForCountsEveryAcknowledgedPut(t *testing.T) {
	address := testserver.Start(t)
	dial := func() (*client.Connection, error) {
		return client.Dial(address, nil, "ycsb", testserver.ProjectPassword)
	}
	r, err := putFor(dial, 3, time.Now().Add(time.Second))
	if err != nil || r.operations == 0 || r.errors != 0 || r.medianLatency > r.latency99thPercentile {
		t.Fatalf("putFor = %+v %v", r, err)
	}
	c, err := dial()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if found, _, v, _, err := c.Get([]byte("k2-0"), 0, 0); err != nil || !found || len(v) != len(value) {
		t.Fatalf("the key of the third connection holds %v %d %v", found, len(v), err)
	}
}
