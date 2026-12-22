# Benchmarks

## Setup

The runs happened on 2026-12-20 and 2026-12-21 with go-ycsb v1.0.3 on Fedora 45's kernel 7.3.9 with SELinux enforcing. Every server instance was an m9g.medium with 1 processor and 3.8 GB of memory, except the four-processor runs, which used an m9g.xlarge. Each store kept its data on an ext4 file system on a 30 GB gp3 volume. Each run loaded 500,000 records of 1 KB through 64 threads, and every rate in this page is in operations per second.

The gologdb server of the network runs, of the load speed, and of the TLS row in the last in-process table was built from commit `e72f9d2` with Go 1.27.5. The four-processor, extended, and in-process gologdb results come from commit `b86cd68` with the same Go release. The Read Buffers section names its own commit.

The matched settings of the network stores are these.

- The stores are gologdb, etcd 3.7.5, and Valkey 9.1.5, and Valkey runs with `appendfsync always`. The comparison table reads the documentation of Valkey 9.2.2 (see [Comparison](comparison.md)).
- Each server listens over TLS with a P-256 certificate from a per-instance certificate authority, and each client verifies the certificate against that authority. Every program uses its own default TLS version and cipher suites.
- Every acknowledged write reached the disk. gologdb commits through a group-commit window of 2 milliseconds, etcd syncs its write-ahead log by default, and Valkey syncs on every write.
- The load generator was an m9g.2xlarge with 8 processors. One go-ycsb process drove each server, and the drivers ran at the same time on the one load generator. Its CPU stayed at or below 25 percent in every run of these three stores.
- Each server started with a fresh load and ran five rounds. A round ran workloads A, B, C, F, D, and E in turn, each at 1 thread and then at 64 threads for 30 seconds. Every table reports the mean of the five rounds, and the spread is the highest minus the lowest round as a percentage of the mean. The minimum and maximum of each cell are in `benchmark/results/ycsb.csv`.

## Network Key-Value Stores

The workload E results list gologdb and etcd, because go-ycsb's Redis binding returns `scan is not supported` from `Scan` (`db/redis/db.go`, line 107).

### One Thread

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 214 | 732 | 979 | 740 | 288 |
| etcd | 452 | 680 | 761 | 698 | 524 |
| Valkey | 416 | 834 | 942 | 827 | 505 |

Workload E reached 516 for gologdb and 41 for etcd.

### 64 Threads

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 10,223 | 31,211 | 53,254 | 32,906 | 11,922 |
| etcd | 3,025 | 5,705 | 10,122 | 7,196 | 3,831 |
| Valkey | 10,133 | 12,650 | 52,031 | 12,762 | 9,972 |

Workload E reached 1,920 for gologdb and 50 for etcd.

### Spread

| Store | Threads | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 1 | 5.5% | 7.5% | 2.1% | 7.2% | 1.9% |
| etcd | 1 | 1.9% | 6.0% | 10.3% | 1.4% | 4.7% |
| Valkey | 1 | 3.4% | 6.3% | 3.4% | 1.4% | 2.8% |
| gologdb | 64 | 3.1% | 30.0% | 6.6% | 6.1% | 6.6% |
| etcd | 64 | 34.4% | 36.9% | 51.8% | 5.7% | 25.2% |
| Valkey | 64 | 0.6% | 0.6% | 1.1% | 0.6% | 22.3% |

Workload E's spread was 21.9 percent at 1 thread and 8.3 percent at 64 threads for gologdb, and 33.1 and 39.2 percent for etcd.

### Load Speed

| Store | Inserts per second |
| --- | --- |
| gologdb | 6,628 |
| etcd | 2,135 |
| Valkey | 9,545 |

### Four Processors

An m9g.xlarge server with 4 processors ran workloads A, B, C, D, and F at 64 threads, three rounds each on a fresh load. These rates come from a separate run with a larger server and three rounds, so they compare only with each other. gologdb's load generator had 8 processors and the other two had 4. The second table gives the load generator's highest CPU of the three rounds.

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 14,178 | 105,557 | 291,646 | 107,705 | 21,097 |
| etcd | 10,094 | 14,392 | 30,567 | 14,310 | 10,372 |
| Valkey | 9,975 | 13,593 | 156,236 | 13,682 | 10,412 |

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 1% | 15% | 44% | 16% | 1% |
| etcd | 6% | 10% | 26% | 11% | 6% |
| Valkey | 1% | 1% | 55% | 1% | 1% |

## In-Process Stores

Each store ran inside the go-ycsb process on the server instance with a sync on every acknowledged write. The runs took five rounds at 64 threads followed by five rounds at 1 thread, and the server's own processor ran the load generator, so the CPU readings in the raw results are the whole machine's. The rows use these settings.

- The gologdb rows use the `store` package with its 2-millisecond group-commit window and two syncs per commit.
- The bbolt rows write through `Batch` with the default maximum delay of 10 milliseconds, so its 1-thread rates follow that delay.
- The Badger rows set `sync_writes` on, and an update that conflicts starts again.
- The Pebble rows use version 1.1.5 with default options and `pebble.Sync` on every write.

### One Thread

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 268 | 2,631 | 108,864 | 2,657 | 1,571 | 405 |
| bbolt | 167 | 1,655 | 321,758 | 1,614 | 1,444 | 248 |
| Badger | 652 | 2,922 | 4,486 | 5,099 | 35 | 1,012 |
| Pebble | 755 | 6,574 | 68,218 | 7,279 | 3,861 | 1,141 |

### 64 Threads

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 13,905 | 41,924 | 146,929 | 54,579 | 3,946 | 19,734 |
| bbolt | 2,236 | 21,985 | 325,418 | 85,707 | 12,150 | 3,340 |
| Badger | 10,528 | 43,817 | 83,391 | 56,593 | 655 | 17,766 |
| Pebble | 18,529 | 28,004 | 77,767 | 47,320 | 7,387 | 22,206 |

### Spread

| Store | Threads | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- | --- |
| gologdb | 1 | 4.4% | 7.3% | 56.2% | 5.4% | 10.8% | 1.7% |
| bbolt | 1 | 4.4% | 5.1% | 2.7% | 6.9% | 7.4% | 2.4% |
| Badger | 1 | 3.9% | 14.2% | 18.7% | 23.5% | 62.1% | 1.8% |
| Pebble | 1 | 2.3% | 2.0% | 2.1% | 3.3% | 1.6% | 0.9% |
| gologdb | 64 | 8.4% | 54.0% | 9.7% | 3.0% | 21.6% | 9.1% |
| bbolt | 64 | 6.3% | 6.9% | 6.6% | 1.5% | 2.5% | 7.7% |
| Badger | 64 | 165.9% | 306.9% | 287.8% | 327.5% | 445.5% | 141.7% |
| Pebble | 64 | 5.9% | 23.2% | 27.1% | 23.4% | 12.9% | 18.1% |

Badger's rates fell across the five rounds. Its workload C rate at 64 threads fell from 245,891 in round 1 to 5,898 in round 5, and the server's I/O wait read 93 to 95 percent from round 3.

### Load Speed

| Store | Inserts per second |
| --- | --- |
| gologdb | 6,990 |
| bbolt | 4,173 |
| Badger | 10,427 |
| Pebble | 22,742 |

### gologdb In-Process and over TLS

The in-process row runs go-ycsb on the server's one processor, and the TLS row runs it on a separate load generator.

| Path | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| In-process | 13,905 | 41,924 | 146,929 | 54,579 | 3,946 | 19,734 |
| Over TLS | 10,223 | 31,211 | 53,254 | 32,906 | 1,920 | 11,922 |

## Syncs per Acknowledged Update

A run of 500 updates from one thread counted the server's sync calls. bbolt's run held 300 updates.

- gologdb made 2.00 `fsync` calls per update, with a mean of 2.65 ms each.
- Valkey made 1.00 `fdatasync` call per update, with a mean of 2.67 ms.
- etcd made 1.04 `fdatasync` calls per update.
- bbolt made 2.00 `fdatasync` calls per update.
- Badger made 0.02 `fsync` calls per update and wrote through files opened with `O_DSYNC`.

A run of 8,000 updates from 16 threads made 0.12 syncs per update for gologdb and Valkey and 0.14 for etcd.

## Extended Operations

The basic operations are get, put, delete, and an ordered scan, and the extended operations are every other operation of gologdb. The extended runs used 500,000 records of 1 KB under the keys `tenant/<n>/item/<id>`, with 100 tenants of 5,000 items each. Each case ran for 15 seconds at 1 thread and at 64 threads over TLS. The gologdb server ran on an m9g.medium with a load generator of its own, an m9g.large. Each case runs in up to two ways for the same task. The `extended` way uses gologdb's extended operation. The `plain` way uses the basic operations alone. Get, put, and delete are one frame in both ways, so the `extended` and `plain` ways are the same operation for them and the tables list one gologdb result.

The bytes are per operation and come from the server's network counters at 1 thread, where "in" is what the server received and "out" is what it sent. The saved column is the `plain` way's total minus the `extended` way's total. The `plain` batch reads the item and the counter and writes both, and it gives up the atomicity of the single batch.

| Operation | extended in | extended out | plain in | plain out | Saved against plain |
| --- | --- | --- | --- | --- | --- |
| get | 113 | 1,093 | 113 | 1,093 | 0 |
| multiget | 635 | 15,284 | 2,260 | 16,795 | 3,136 |
| put | 1,108 | 87 | 1,108 | 87 | 0 |
| delete | 102 | 87 | 102 | 87 | 0 |
| exists | 113 | 89 | 113 | 1,093 | 1,004 |
| listkeys | 108 | 3,384 | 210 | 104,072 | 100,790 |
| limit | 160 | 10,454 | 9,871 | 5,197,283 | 5,196,540 |
| reverse | 160 | 10,454 | 10,045 | 5,197,312 | 5,196,743 |
| cursor | 222 | 104,072 | 4,521 | 2,702,709 | 2,602,936 |
| count | 104 | 87 | 258 | 165,512 | 165,579 |
| groupcount | 95 | 2,383 | 34,088 | 16,538,652 | 16,570,262 |
| condget | 113 | 89 | 113 | 1,093 | 1,004 |
| batch | 1,288 | 1,192 | 1,425 | 1,363 | 308 |
| lease | 114 | 87 | 185 | 172 | 156 |

The next table gives rates in operations per second and latencies in microseconds. A batch at 64 threads can fail its condition, because 64 threads update the same 100 counters at once.

| Operation | Way | Rate at 1 thread | p50 at 1 thread | p99 at 1 thread | Rate at 64 threads | p50 at 64 threads | p99 at 64 threads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| get | extended | 8,888 | 109 | 152 | 102,320 | 529 | 4,419 |
| multiget | extended | 4,075 | 195 | 1,123 | 7,889 | 6,151 | 25,523 |
| multiget | plain | 477 | 2,063 | 2,998 | 5,614 | 10,005 | 25,969 |
| put | extended | 133 | 7,506 | 7,731 | 6,913 | 8,805 | 29,672 |
| delete | extended | 134 | 7,466 | 7,626 | 8,031 | 7,861 | 8,220 |
| exists | extended | 9,504 | 100 | 200 | 145,794 | 407 | 1,694 |
| exists | plain | 9,200 | 102 | 151 | 101,348 | 535 | 4,667 |
| listkeys | extended | 7,268 | 115 | 267 | 26,004 | 1,175 | 11,654 |
| listkeys | plain | 1,162 | 444 | 3,835 | 2,281 | 23,190 | 69,951 |
| limit | extended | 5,145 | 149 | 721 | 15,471 | 2,323 | 17,842 |
| limit | plain | 37 | 26,321 | 57,816 | 66 | 907,840 | 1,577,586 |
| reverse | extended | 5,477 | 139 | 732 | 14,963 | 2,418 | 18,207 |
| reverse | plain | 36 | 24,802 | 60,764 | 65 | 932,982 | 1,627,325 |
| cursor | extended | 1,121 | 459 | 3,649 | 2,229 | 23,807 | 70,517 |
| cursor | plain | 70 | 8,589 | 34,382 | 105 | 532,394 | 1,436,880 |
| count | extended | 4,820 | 208 | 244 | 13,804 | 4,607 | 9,417 |
| count | plain | 567 | 755 | 19,591 | 859 | 79,084 | 109,688 |
| groupcount | extended | 114 | 8,652 | 10,251 | 115 | 558,410 | 596,355 |
| groupcount | plain | 7 | 138,626 | 186,136 | 15 | 4,016,114 | 6,094,068 |
| condget | extended | 10,375 | 90 | 143 | 156,437 | 354 | 1,235 |
| condget | plain | 8,556 | 109 | 157 | 106,174 | 486 | 4,534 |
| batch | extended | 128 | 7,715 | 8,195 | 6,264 | 9,547 | 35,985 |
| batch | plain | 65 | 15,462 | 15,794 | 3,444 | 17,818 | 47,872 |
| lease | extended | 134 | 7,469 | 7,659 | 7,998 | 7,942 | 8,284 |
| lease | plain | 184 | 7,517 | 7,744 | 51,195 | 289 | 12,723 |

## Read Buffers

The server reads each value into its reply and keeps one reply buffer of at most 256 KiB and one frame buffer for each connection (see [Limits](limits.md)). These runs differ from the runs above in setup, so their rates stay apart from those tables.

- The server ran at commit 71b53f0 on one processor (`taskset -c 0`) with plain loopback and a data directory on memory-backed storage, so every sync cost nothing. go-ycsb ran on three other processors, and each run lasted 30 seconds after a load of 500,000 records of ten 100-byte fields.
- Cells use the convention in Setup, with the minimum and maximum of the five runs in parentheses.

| workload, threads | operations per second | p50, µs | p99, µs | bytes allocated per operation | collector's share of the Go runtime's CPU time | peak PSS, MB |
|---|---|---|---|---|---|---|
| C 64 | 114,739 (89,883 to 129,036) | 481 (466 to 523) | 11,157 (8,423 to 14,191) | 439 | 2.9% (2.2 to 3.6) | 171 (168 to 174) |
| C 256 | 122,022 (119,312 to 125,626) | 2,003 (1,976 to 2,033) | 21,839 (16,703 to 26,895) | 446 | 2.4% (2.0 to 2.9) | 217 (213 to 220) |
| E 64 | 16,550 (12,659 to 18,504) | 3,312 (3,161 to 3,679) | 25,925 (19,471 to 39,231) | 15,690 | 10.6% (9.2 to 11.8) | 251 (237 to 263) |
| E 256 | 16,936 (14,788 to 18,174) | 14,201 (13,575 to 15,383) | 71,375 (50,591 to 110,911) | 15,936 | 8.5% (7.2 to 9.8) | 331 (325 to 338) |

Memory still swells under load: C at 256 threads peaks at 217 MB against a live heap of about 100 MB.

## Synchronous Writes

`TestMeasureSynchronousWrites` in the server's package runs a primary with and without `-synchronous-followers 1` and a follower of it in the same process, over plain TCP on the loopback interface. The runs happened on 2026-12-21 on the development machine, a virtual machine with 2 processors. Each cell is one run, and the Ratio column divides the two rates of a row. Each run wrote 100-byte values for 3 seconds from 1, 64, or 256 connections. The disk rows kept both stores on the machine's XFS root, where a 4 KiB append and sync took 0.24 milliseconds at the median, and the memory rows kept them on tmpfs, where a sync costs nothing.

| Store location | Connections | Rate without the follower | Rate with it | Ratio |
| --- | --- | --- | --- | --- |
| Disk | 1 | 224 | 143 | 0.64 |
| Disk | 64 | 11,336 | 8,356 | 0.74 |
| Disk | 256 | 38,704 | 26,651 | 0.69 |
| Memory | 1 | 355 | 337 | 0.95 |
| Memory | 64 | 17,174 | 15,426 | 0.90 |
| Memory | 256 | 48,995 | 42,027 | 0.86 |

The median latency at 1 connection rose from 3.4 to 5.5 milliseconds on disk and from 2.4 to 2.6 milliseconds in memory. The loopback runs measure the server and the client with a network round trip of zero length, and the tmpfs runs measure the store with sync calls that return at once.

The compaction run loaded 64 MiB of 256 KiB values and wrote 1000-byte values from 8 connections while one compaction ran. The 99th-percentile latency of the writes that overlapped the compaction rose from 119 to 198 milliseconds on disk and from 115 to 199 milliseconds in memory (see [Restarts and Compactions](replication.md#restarts-and-compactions)). Between 8 and 16 writes overlapped each compaction.

## Errors

The go-ycsb runs above let in-flight operations finish (go-ycsb's `finishoperations`) and retry Badger conflicts, and they reported zero errors. Without those two settings, go-ycsb counts errors from two sources. The extended runs recorded 5 failed batch conditions for the `extended` way at 64 threads.

- etcd's workload A counts one error for each thread. The scripts end go-ycsb with a signal, which cancels each thread's in-flight operation with `context canceled`. A run at 1 thread counted 1 such error and a run at 64 threads counted 64.
- Badger's workload A, B, and F runs at 64 threads counted 30 to 41 `Transaction Conflict. Please retry` errors, because the binding's update reads and writes a record in one optimistic transaction and gives up on a conflict. The patch retries on `badger.ErrConflict`.

## Rerunning

`GOLOGDB_MEASURE=1 TMPDIR=DIRECTORY go test -run TestMeasureSynchronousWrites -v .` in the server's package runs the synchronous-write measurements on the directory's file system.

The scripts in `benchmark/scripts` start the instances and run each plan, and `benchmark/results/ycsb.csv` and `benchmark/results/extended.csv` summarize the console results. The go-ycsb bindings are in `benchmark/ycsb`, and `benchmark/go-ycsb.patch` holds the changes to go-ycsb that the runs used. The server and its protocol are documented in [Protocol](protocol.md) and [Credentials](credentials.md).
