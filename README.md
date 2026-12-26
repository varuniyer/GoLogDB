# GoLogDB

<p><img src="docs/logo.svg" alt="The logo shows a database in three parts, each with its own key." height="200"></p>

GoLogDB is a key-value store for one user, written in Go. It keeps its keys and values in a B+tree on disk behind a write-ahead log, and its code imports Go's standard library alone. A server puts the store on a network for several projects, each with a credential that reaches only its own keys, and a Go client and a Python client speak to it. Beyond get, put, and delete, it offers range scan and range delete, scans without values, counts of keys and counts grouped by a delimiter or a length, multi-key writes that apply together, put and delete that return the previous value, add in the batch, conditions on a key's version, its value, or a range, put with a time to live, and a request for the last sequence number.

The server compresses values of 256 bytes or more with deflate by default. A client's read set commits a transaction's writes only while every read still holds. A primary can hold each write's reply until a chosen number of replicas hold the write. The tests check that an acknowledged commit survives a power cut, on a model of the disk and on ext4 and XFS. Its memory holds a node cache and the changes since the last checkpoint.

## Quickstart

You need Go, Python, and a checkout of this repository. The steps run the server on a loopback address over plain TCP (see [Server](docs/server.md) for TLS).

1. Build the server and hash an administrative password, which `gologdb hash` reads from your terminal with the echo off (see [Credentials](docs/credentials.md)):
   ```
   go build -o gologdb
   ./gologdb hash > admin-password-hash
   ```
2. Start the server on a new directory. Its first log line names `127.0.0.1:7001`:
   ```
   mkdir data
   ./gologdb -data-directory data -admin-password-hash admin-password-hash
   ```
3. Install the Python client from the checkout. `pip install "git+https://github.com/varuniyer/GoLogDB@<commit>#subdirectory=clients/python"` installs it from a commit without a checkout:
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

   	"GoLogDB/store"
   )

   func main() {
   	s, err := store.Open(".")
   	if err != nil {
   		log.Fatal(err)
   	}
   	defer s.Close()
   	if err := s.Update(func(transaction *store.Transaction) error {
   		transaction.Put([]byte("greeting"), []byte("hello"))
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

The table compares GoLogDB with etcd v3.7.5, FoundationDB 8.0.1, TiKV v8.5.8, Amazon DynamoDB (API version 2012-08-10), and Valkey 9.2.2. The page [Comparison](docs/comparison.md) holds the definition of each row, the source of each cell, and each server's language and way of running.

### Reads

| Row | GoLogDB | etcd | FoundationDB | TiKV | Amazon DynamoDB | Valkey |
| --- | --- | --- | --- | --- | --- | --- |
| Version with a read | ✅ | ✅ | ❌ | ✅ | ❌ | ❌ |
| Read of several keys | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |
| Unchanged value left out | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ |

### Scans

| Row | GoLogDB | etcd | FoundationDB | TiKV | Amazon DynamoDB | Valkey |
| --- | --- | --- | --- | --- | --- | --- |
| Range scan | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ |
| Scan without values | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |
| Scan limit | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ |
| Reverse scan | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ |
| Scan from a named key | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ |
| More-keys flag | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ |

### Counts

| Row | GoLogDB | etcd | FoundationDB | TiKV | Amazon DynamoDB | Valkey |
| --- | --- | --- | --- | --- | --- | --- |
| Count of keys | ✅ | ✅ | ❌ | ✅ | ✅ | ❌ |
| Count grouped by a delimiter | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ |
| Count grouped by a length | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ |

### Writes

| Row | GoLogDB | etcd | FoundationDB | TiKV | Amazon DynamoDB | Valkey |
| --- | --- | --- | --- | --- | --- | --- |
| Multi-key writes apply together | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Condition on a key's version | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ |
| Condition on a key's value | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Condition on a range | ✅ | ✅ | ✅ | ❌ | ❌ | ❌ |
| Delete in the batch | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Add in the batch | ✅ | ❌ | ✅ | ❌ | ✅ | ✅ |
| Conflict check of reads | ✅ | ✅ | ✅ | ❌ | ❌ | ✅ |
| Delete of a range | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ |
| Write returns the previous value | ✅ | ✅ | ❌ | ✅ | ✅ | ✅ |

### Leases

| Row | GoLogDB | etcd | FoundationDB | TiKV | Amazon DynamoDB | Valkey |
| --- | --- | --- | --- | --- | --- | --- |
| Put with a time to live | ✅ | ❌ | ❌ | ✅ | ✅ | ✅ |
| Expiry instant in the reply | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ |

### Servers

| Row | GoLogDB | etcd | FoundationDB | TiKV | Amazon DynamoDB | Valkey |
| --- | --- | --- | --- | --- | --- | --- |
| A copy that follows writes | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| A write waits for the copy | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| Credential limited to its own keys | ✅ | ✅ | ❌ | ❌ | ✅ | ✅ |
| Data larger than memory | ✅ | ❌ | ✅ | ✅ | ✅ | ❌ |

Among etcd, FoundationDB, TiKV, Amazon DynamoDB, and Valkey at the versions listed, only GoLogDB has ✅ in the rows for unchanged value left out, count grouped by a delimiter, count grouped by a length, and expiry instant in the reply.

## Benchmark

go-ycsb ran workloads A to F with 64 threads over 500,000 records of 1 KB against GoLogDB, etcd 3.7.5, and Valkey 9.2.2 with `appendfsync always`. Each server ran over TLS on one processor with 3.9 GB of memory and synced every acknowledged write, and go-ycsb ran on three other processors of the same instance over loopback. Each rate is the mean ± sample standard deviation across five instances, in operations per second, of each instance's mean over five 30-second runs.

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| GoLogDB | 13,341 ± 212 | 32,446 ± 1,462 | 118,645 ± 2,125 | 63,689 ± 3,319 | 18,769 ± 378 |
| etcd | 3,515 ± 157 | 7,075 ± 145 | 13,145 ± 215 | 7,198 ± 109 | 4,454 ± 118 |
| Valkey | 12,532 ± 129 | 17,066 ± 38 | 154,161 ± 2,006 | 16,910 ± 113 | 13,314 ± 108 |

Workload E, the scan workload, reached 4,518 ± 71 for GoLogDB and 46 ± 3 for etcd, and go-ycsb's Redis binding returns an error for scans. At 64 threads GoLogDB's rate was the highest of the three on workloads A, B, D, and F, and Valkey's was the highest on workload C. At one thread GoLogDB's rate was the lowest of the three on workloads A, B, D, and F, and the highest on workload C. The benchmark page holds the 1-thread and 64-thread runs, the in-process stores, the four-processor runs, the synchronous writes across two instances, and the bytes that each extended operation saves (see [Benchmarks](docs/benchmarks.md)).

## Documentation

- [Server](docs/server.md) lists the server's flags and states how it commits.
- [Protocol](docs/protocol.md) states every frame that a client and the server exchange.
- [Credentials](docs/credentials.md) states what a project's credential and the administrative credential reach, and how they change while the server runs.
- [Go Client](docs/go-client.md) lists the Go client's calls, errors, read set, and scan options.
- [Python Client](docs/python-client.md) lists the Python client's calls and states how its read set records reads and commits them.
- [Operations](docs/operations.md) lists the reads and writes of the package and states what a version is.
- [File Formats and Recovery](docs/format.md) states the bytes of the log, the tree, and the value files and how the store checkpoints and recovers.
- [Durability](docs/durability.md) states the store's durability claim and the tests behind it.
- [Replication](docs/replication.md) states what a replica is, how to start and promote one, what the stream exposes, and how a primary waits for replicas before it answers a write.
- [Backup](docs/backup.md) states what a backup of the store is and which functions write and verify one.
- [Limits](docs/limits.md) states what the store costs in memory, at its start, and at each commit and checkpoint, and the server's limits on connections and frames.
- [Comparison](docs/comparison.md) cites the source of each cell of the comparison table and defines its rows.
- [Benchmarks](docs/benchmarks.md) states the setup of the go-ycsb runs and reports the 1-thread and 64-thread runs, the in-process stores, the four-processor runs, load speed, syncs, the bytes and latency of each extended operation, and the rate of synchronous writes.
- [Layout](docs/layout.md) names the files of the repository.
