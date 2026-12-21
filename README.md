# gologdb

gologdb is a key-value store for one user, written in Go. It keeps its keys and values in an append-only log, and its code imports Go's standard library alone. A server puts the store on a network for several projects, each with a credential that reaches only its own keys, and a Python client speaks to it. Beyond get, put, and delete, it offers multi-key get, scan without values, count under a prefix, count grouped by a delimiter and by a length, get that skips an unchanged value, multi-key writes that apply together, add in the batch, and put with a time to live. CI checks that an acknowledged commit survives a power cut, on a model of the disk and on ext4 and XFS. Its index holds every key in memory.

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

The table compares gologdb with etcd v3.7.5, FoundationDB 8.0.1, NATS (nats-server v2.15.4 with nats.go v1.56.0), and TiKV v8.5.8. The page [Comparison](docs/comparison.md) holds the definition of each row, the source of each cell, and each server's language and way of running.

### Reads

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Multi-key get | ✅ | ✅ | ❌ | ❌ | ✅ |
| Version with a read | ✅ | ✅ | ❌ | ✅ | ✅ |
| Get that skips an unchanged value | ✅ | ✅ | ❌ | ❌ | ❌ |

### Scans

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Prefix scan | ✅ | ✅ | ✅ | ❌ | ✅ |
| Scan without values | ✅ | ✅ | ❌ | ✅ | ✅ |
| Scan limit | ✅ | ✅ | ✅ | ❌ | ✅ |
| Reverse scan | ✅ | ✅ | ✅ | ❌ | ✅ |
| Scan from a given key | ✅ | ✅ | ✅ | ❌ | ✅ |
| More-keys flag | ✅ | ✅ | ✅ | ❌ | ❌ |

### Counts

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Count under a prefix | ✅ | ✅ | ❌ | ❌ | ✅ |
| Count grouped by a delimiter | ✅ | ❌ | ❌ | ❌ | ❌ |
| Count grouped by a length | ✅ | ❌ | ❌ | ❌ | ❌ |

### Writes

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Multi-key writes apply together | ✅ | ✅ | ✅ | ❌ | ✅ |
| Condition on a key's version | ✅ | ✅ | ❌ | ✅ | ❌ |
| Condition on a key's absence | ✅ | ✅ | ❌ | ✅ | ✅ |
| Delete in the batch | ✅ | ✅ | ✅ | ❌ | ✅ |
| Add in the batch | ✅ | ❌ | ✅ | ❌ | ❌ |
| Conflict check of reads | ❌ | ❌ | ✅ | ❌ | ✅ |
| Delete of a prefix | ❌ | ✅ | ✅ | ❌ | ✅ |

### Leases

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Put with a time to live | ✅ | ❌ | ❌ | ✅ | ✅ |
| Expiry instant in the reply | ✅ | ❌ | ❌ | ❌ | ❌ |

### Credentials

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Credentials limited to a prefix | ✅ | ✅ | ❌ | ✅ | ❌ |

### Servers

| Row | gologdb | etcd | FoundationDB | NATS | TiKV |
| --- | --- | --- | --- | --- | --- |
| Replication | ❌ | ✅ | ✅ | ✅ | ✅ |

Among etcd, FoundationDB, NATS, and TiKV at the versions listed, only gologdb has ✅ in the rows for count grouped by a delimiter, count grouped by a length, and expiry instant in the reply.


## Benchmark

go-ycsb ran workloads A to F with 64 threads over 500,000 records of 1 KB against gologdb, etcd 3.7.5, and Valkey 9.1.5 with `appendfsync always`. Each server ran over TLS on an m9g.medium with one processor and synced every acknowledged write, and a separate m9g.2xlarge ran the load. Each rate is the mean of five 30-second runs in operations per second.

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 10,848 | 30,676 | 53,254 | 32,906 | 11,922 |
| etcd | 4,235 | 6,447 | 14,049 | 8,240 | 4,670 |
| Valkey | 10,231 | 12,891 | 54,855 | 12,970 | 10,066 |

Workload E, the scan workload, reached 1,920 for gologdb and 48 for etcd, and go-ycsb's Redis binding returns an error for scans. At 64 threads gologdb's rate was the highest of the three on workloads A, B, D, and F, and Valkey's was 54,855 against gologdb's 53,254 on workload C. At one thread gologdb's workload A rate of 222 was the lowest of the three. The benchmark page holds the 1-thread and 64-thread runs, the in-process stores, the four-processor runs, and the bytes that each tier 2 operation saves (see [Benchmarks](docs/benchmarks.md)).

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
- [Benchmarks](docs/benchmarks.md) states the setup of the go-ycsb runs and reports the 1-thread and 64-thread runs, the in-process stores, the four-processor runs, load speed, syncs, and the bytes and latency of each tier 2 operation.
- [Layout](docs/layout.md) names the files of the repository.
