# gologdb

gologdb is a key-value store for one user, written in Go. It keeps its keys and values in an append-only log, and its code imports Go's standard library alone. A server puts the store on a network for several projects, each with a credential that reaches only its own keys, and a Python client speaks to it. Beyond get, put, and delete, it offers multi-get, keys-only prefix scan, count, grouped count, a get that skips an unchanged value, atomic batch, atomic add, and lease. CI checks that an acknowledged commit survives a power cut, on a model of the disk and on ext4 and XFS. Its index holds every key in memory.

## Quickstart

You need Go, Python, and a checkout of this repository. The steps run the server on a loopback address over plain TCP (see [Server](docs/server.md) for TLS).

1. Build the server and hash an administrative password, which `gologdb hash` reads from your terminal with the echo off (see [Credentials](docs/credentials.md)):
   ```
   go build
   ./gologdb hash > admin-password-hash
   ```
2. Start the server on a new directory. Its first log line names `127.0.0.1:7001`:
   ```
   mkdir data
   ./gologdb -data data -admin-password-hash admin-password-hash
   ```
3. Install the Python client from the checkout. `pip install "git+https://github.com/varuniyer/gologdb@<commit>#subdirectory=clients/python"` installs it from a commit without a checkout:
   ```
   pip install ./clients/python
   ```
4. In Python, create a project's credential as `admin`, then write and read a key as the project (see [Protocol](docs/protocol.md) for every operation):
   ```python
   import getpass
   import gologdb

   with gologdb.Client("127.0.0.1", 7001, "admin", getpass.getpass("Administrative password: ")) as admin:
       admin.set_credential("example", getpass.getpass("New password of example: "))

   with gologdb.Client("127.0.0.1", 7001, "example", getpass.getpass("Password of example: ")) as client:
       version = client.put(b"greeting", b"hello")
       print(client.get(b"greeting"), version)
   ```

## Quickstart for the Go Package

1. Run the tests (see [Durability](docs/durability.md) for what they cover):
   ```
   go test ./store
   ```
2. Write a program in the checkout that opens a store, commits a key, and reads it back (see [Operations](docs/operations.md)):
   ```go
   package main

   import (
   	"fmt"
   	"log"

   	"gologdb/store"
   )

   func main() {
   	s, err := store.Open(".")
   	if err != nil {
   		log.Fatal(err)
   	}
   	defer s.Close()
   	if err := s.Update(func(tx *store.Transaction) error {
   		tx.Put([]byte("greeting"), []byte("hello"))
   		return nil
   	}); err != nil {
   		log.Fatal(err)
   	}
   	s.View(func(r store.Reader) error {
   		value, version, _, err := r.Get([]byte("greeting"))
   		fmt.Printf("%s at version %d\n", value, version)
   		return err
   	})
   }
   ```
3. Save it as `example/main.go`, make a directory for the store, and run the program in it. It prints `hello at version 1`, and a second run prints version 2:
   ```
   mkdir data && cd data && go run ../example
   ```

## Comparison

The table compares gologdb with etcd v3.7.5, FoundationDB 8.0.1, NATS JetStream key-value (nats-server v2.15.4), and TiKV v8.5.8, and the sources of every cell and the meaning of each row are in [Comparison](docs/comparison.md).

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Multi-get | yes | partial: Txn of Range requests | no | no | yes |
| Keys-only prefix scan | yes | yes | no | partial: subject filters, not byte prefixes | yes |
| Scan limit, reverse, resume | yes | yes | yes | no | yes |
| Count | yes | yes | no | no | partial: inside checksum call |
| Grouped count | yes | no | no | no | no |
| Get that skips an unchanged value | yes | partial: built from Txn | no | no | no |
| Atomic batch | yes | yes | partial: conflict checks, no versions | partial: one key per call | partial: absence checks only |
| Atomic add | yes | no | yes | no | no |
| Lease | yes | partial: separate lease objects | no | partial: per-key TTL, no owner | partial: TTL on puts, no owner |
| Credentials confined to a key prefix | yes | yes | no | partial: subject permissions per user | no |
| Server in one program | yes | yes | partial: fdbmonitor runs fdbserver | yes | no |
| Language | Go | Go | C++ | Go | Rust |
| Replication | no | yes | yes | yes | yes |

Among etcd, FoundationDB, NATS JetStream key-value, and TiKV at the versions listed, only gologdb's cells read `yes` for a grouped count, a get that skips an unchanged value, and a lease, so its set of operations is one that none of them offers whole.

## Benchmark

go-ycsb ran workloads A to F with 64 threads over 500,000 records of 1 KB, for 60 seconds each, against gologdb over TLS, PostgreSQL 18.3, etcd 3.7.5, and Valkey 9.1.5 with `appendfsync always`. The server was an m9g.medium with one processor, and a separate m9g.xlarge ran the load. The rates are operations per second.

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 13,478 | 30,636 | 96,448 | 37,363 | 19,533 |
| PostgreSQL | 22,095 | 29,925 | 32,454 | 30,937 | 24,713 |
| etcd | 6,266 | 9,638 | 32,247 | 9,407 | 6,264 |
| Valkey | 10,158 | 13,926 | 204,247 | 14,071 | 10,436 |

Workload E, the scan workload, reached 1,940 for gologdb, 9,049 for PostgreSQL, and 34 for etcd. At 64 threads gologdb ranked first of the four on workloads B and D, second on C behind Valkey, and second on A and F behind PostgreSQL. At one thread its workload A rate of 264 was the lowest of the four, and its scans trailed PostgreSQL's at every thread count. The benchmark page holds every thread count and the other measurements (see [Benchmarks](docs/benchmarks.md)).

## Documentation

- [Server](docs/server.md) lists the server's flags and states how it commits.
- [Protocol](docs/protocol.md) states every frame that a client and the server exchange.
- [Credentials](docs/credentials.md) states what a project's credential and the administrative credential reach, and how they change while the server runs.
- [Operations](docs/operations.md) lists the reads and writes of the package and states what a version is.
- [Log Format and Replay](docs/format.md) states the bytes of the log and what the store does with a segment when it opens.
- [Durability](docs/durability.md) states the store's durability claim and the tests behind it.
- [Limits](docs/limits.md) states what the store costs in memory, at its start, and at each commit, and the server's limits on connections and frames.
- [System Call Lists](docs/system-calls.md) covers the lists of the system calls that the server reaches and the commands that write them.
- [Comparison](docs/comparison.md) cites the source of each cell of the comparison table and defines its rows.
- [Benchmarks](docs/benchmarks.md) states the setup of the go-ycsb runs and reports every thread count, the embedded stores, load speed, data size, memory, syncs, and bytes on the wire.
- [Layout](docs/layout.md) names the files of the repository.
