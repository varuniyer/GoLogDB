package main

import (
	"testing"
	"time"

	"gologdb/benchmark/internal/testserver"
)

func TestUpperBound(t *testing.T) {
	if got := upperBound("tenant/007/item/"); got != "tenant/007/item0" {
		t.Fatalf("upperBound = %q", got)
	}
	if itemKey(7, 42) != "tenant/007/item/00042" || tenantPrefix(7) != "tenant/007/item/" {
		t.Fatalf("keys: %q %q", itemKey(7, 42), tenantPrefix(7))
	}
}

// TestGologdbCases loads two tenants into the server and runs every case of the plain and tier2 ways for a second each,
// which fails on an operation whose result differs from the case's expectation.
func TestGologdbCases(t *testing.T) {
	tenants = 2
	e := &env{addr: testserver.Start(t), password: testserver.ProjectPassword, secs: time.Second}
	loadGologdb(e)
	for _, c := range cases() {
		if c.way == "pg" {
			continue
		}
		if failed := runCase(e, c, 2); failed != 0 {
			t.Errorf("%s %s: %d operations failed", c.name, c.way, failed)
		}
	}
}
