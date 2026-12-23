package main

import (
	"testing"
	"time"

	"GoLogDB/benchmark/internal/testserver"
)

func TestUpperBound(t *testing.T) {
	if got := upperBound("tenant/007/item/"); got != "tenant/007/item0" {
		t.Fatalf("upperBound = %q", got)
	}
	if itemKey(7, 42) != "tenant/007/item/00042" || tenantPrefix(7) != "tenant/007/item/" {
		t.Fatalf("keys: %q %q", itemKey(7, 42), tenantPrefix(7))
	}
}

// TestEachBenchmarkCaseRunsOnce loads two tenants into the server and runs every case for a second each,
// which fails on an operation whose result differs from the case's expectation.
func TestEachBenchmarkCaseRunsOnce(t *testing.T) {
	tenants = 2
	run := &benchmarkRun{address: testserver.Start(t), password: testserver.ProjectPassword, runDuration: time.Second}
	loadGologdb(run)
	for _, benchmarkCase := range cases() {
		if failed := runCase(run, benchmarkCase, 2); failed != 0 {
			t.Errorf("%s %s: %d operations failed", benchmarkCase.name, benchmarkCase.variant, failed)
		}
	}
}
