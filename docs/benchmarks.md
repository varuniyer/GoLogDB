# Benchmarks

## Setup

The runs happened on 2026-12-22 with go-ycsb v1.0.3 on Fedora 45's kernel 7.3.9 with SELinux enforcing, in us-east-2. Every server instance was an m9g.medium with 1 processor and 3.8 GB of memory, except the four-processor runs and the read-buffers runs, which used an m9g.xlarge, and the in-process synchronous writes, which used an m9g.large. A load generator and its server ran in one availability zone, us-east-2c, except the four-processor Valkey pair and the read-buffers instance, which ran in us-east-2a. Each store kept its data on an ext4 file system on a 30 GB gp3 volume. Each run loaded 500,000 records of 1 KB through 64 threads, and every rate in this page is in operations per second.

The gologdb server of the network runs was built from commit `98558a8` and every other gologdb server from commit `f4025d5`, both with Go 1.27.5.

The matched settings of the network stores are these.

- The stores are gologdb, etcd 3.7.5, and Valkey 9.2.2 built from its release archive with TLS, and Valkey runs with `appendfsync always` (see [Comparison](comparison.md)).
- Each server listens over TLS with a P-256 certificate from a per-instance certificate authority, and each client verifies the certificate against that authority. Every program uses its own default TLS version and cipher suites.
- Every acknowledged write reached the disk. gologdb commits through a group-commit window of 2 milliseconds, etcd syncs its write-ahead log by default, and Valkey syncs on every write.
- The load generator was an m9g.2xlarge with 8 processors. One go-ycsb process drove each server, and the drivers ran at the same time on the one load generator. Its CPU reached 55 percent at most in any run of these three stores.
- Each server started with a fresh load and ran five rounds. A round ran workloads A, B, C, F, D, and E in turn, each at 1 thread and then at 64 threads for 30 seconds. Every table reports the mean of the five rounds, and the spread is the highest minus the lowest round as a percentage of the mean. The minimum and maximum of each cell are in `benchmark/results/ycsb.csv`.

## Network Key-Value Stores

The workload E results list gologdb and etcd, because go-ycsb's Redis binding returns `scan is not supported` from `Scan` (`db/redis/db.go`, line 107).

### One Thread

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 257 | 1,801 | 6,862 | 1,879 | 382 |
| etcd | 785 | 1,999 | 2,700 | 2,317 | 1,023 |
| Valkey | 697 | 4,583 | 23,685 | 4,348 | 1,006 |

Workload E reached 1,240 for gologdb and 45 for etcd.

### 64 Threads

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 12,632 | 24,089 | 118,120 | 40,992 | 17,812 |
| etcd | 2,848 | 5,186 | 9,080 | 6,614 | 3,620 |
| Valkey | 9,730 | 13,516 | 162,750 | 13,614 | 10,424 |

Workload E reached 4,342 for gologdb and 52 for etcd.

### Spread

| Store | Threads | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 1 | 4.8% | 12.6% | 14.6% | 4.7% | 2.0% |
| etcd | 1 | 5.2% | 1.7% | 5.8% | 3.9% | 1.7% |
| Valkey | 1 | 3.5% | 34.5% | 89.2% | 28.0% | 9.7% |
| gologdb | 64 | 26.6% | 123.0% | 8.7% | 83.7% | 41.6% |
| etcd | 64 | 16.0% | 4.6% | 6.8% | 6.7% | 15.4% |
| Valkey | 64 | 21.7% | 0.7% | 5.8% | 0.7% | 0.5% |

Workload E's spread was 14.5 percent at 1 thread and 7.7 percent at 64 threads for gologdb, and 29.3 and 26.7 percent for etcd. gologdb's log grew to 3.2 GB over the five rounds against 3.8 GB of memory, and its rates at 64 threads fell in rounds 3 to 5, where the server's I/O wait read 80 to 90 percent.

### Load Speed

| Store | Inserts per second |
| --- | --- |
| gologdb | 7,101 |
| etcd | 2,386 |
| Valkey | 9,373 |

### Four Processors

An m9g.xlarge server with 4 processors ran workloads A, B, C, D, and F at 64 threads, three rounds each on a fresh load, with an m9g.xlarge load generator of 4 processors for each store. These rates come from a separate run with a larger server and three rounds, so they compare only with each other. The second table gives the load generator's highest CPU of the three rounds.

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 14,188 | 109,583 | 359,264 | 112,178 | 21,148 |
| etcd | 10,024 | 14,455 | 30,336 | 14,394 | 10,356 |
| Valkey | 10,079 | 13,483 | 170,206 | 13,536 | 10,366 |

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 1% | 15% | 52% | 17% | 1% |
| etcd | 6% | 11% | 25% | 11% | 6% |
| Valkey | 1% | 1% | 52% | 1% | 1% |

## In-Process Stores

Each store ran inside the go-ycsb process on the server instance with a sync on every acknowledged write. The runs took five rounds at 64 threads followed by five rounds at 1 thread, and the server's own processor ran the load generator, so the CPU readings in the raw results are the whole machine's. The rows use these settings.

- The gologdb rows use the `store` package with its 2-millisecond group-commit window and two syncs per commit.
- The bbolt rows write through `Batch` with the default maximum delay of 10 milliseconds, so its 1-thread rates follow that delay.
- The Badger rows set `sync_writes` on, and an update that conflicts starts again.
- The Pebble rows use version 1.1.5 with default options and `pebble.Sync` on every write.

### One Thread

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 268 | 2,597 | 129,997 | 2,653 | 1,586 | 402 |
| bbolt | 166 | 1,634 | 320,859 | 1,621 | 1,464 | 249 |
| Badger | 658 | 3,075 | 4,878 | 5,321 | 39 | 1,025 |
| Pebble | 757 | 6,497 | 59,174 | 7,201 | 3,884 | 1,132 |

### 64 Threads

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 14,129 | 43,906 | 153,880 | 52,801 | 4,003 | 19,643 |
| bbolt | 2,238 | 21,975 | 321,507 | 85,576 | 12,112 | 3,344 |
| Badger | 10,283 | 35,958 | 87,841 | 51,803 | 641 | 16,527 |
| Pebble | 18,186 | 24,599 | 63,500 | 46,334 | 7,395 | 18,771 |

### Spread

| Store | Threads | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- | --- |
| gologdb | 1 | 3.6% | 4.2% | 51.2% | 2.5% | 22.9% | 2.5% |
| bbolt | 1 | 2.0% | 5.6% | 2.2% | 2.4% | 2.6% | 3.5% |
| Badger | 1 | 5.7% | 13.6% | 28.6% | 21.3% | 43.8% | 4.2% |
| Pebble | 1 | 1.4% | 1.2% | 2.9% | 5.2% | 1.0% | 0.7% |
| gologdb | 64 | 0.7% | 40.2% | 6.2% | 48.6% | 22.2% | 20.4% |
| bbolt | 64 | 6.3% | 7.2% | 8.1% | 1.1% | 1.9% | 7.4% |
| Badger | 64 | 174.9% | 344.2% | 273.4% | 364.4% | 448.6% | 151.4% |
| Pebble | 64 | 10.2% | 13.8% | 41.7% | 10.6% | 13.1% | 25.9% |

Badger's rates fell across the five rounds. Its workload C rate at 64 threads fell from 245,590 in round 1 to 5,453 in round 5, and the server's I/O wait read 95 percent from round 3.

### Load Speed

| Store | Inserts per second |
| --- | --- |
| gologdb | 6,905 |
| bbolt | 4,149 |
| Badger | 10,482 |
| Pebble | 22,773 |

### gologdb In-Process and over TLS

The in-process row runs go-ycsb on the server's one processor, and the TLS row runs it on a separate load generator.

| Path | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| In-process | 14,129 | 43,906 | 153,880 | 52,801 | 4,003 | 19,643 |
| Over TLS | 12,632 | 24,089 | 118,120 | 40,992 | 4,342 | 17,812 |

## Syncs per Acknowledged Update

A run of 500 updates from one thread counted the server's sync calls. bbolt's run held 300 updates.

- gologdb made 2.00 `fsync` calls per update, with a mean of 2.65 ms each.
- Valkey made 1.00 `fdatasync` call per update, with a mean of 2.67 ms.
- etcd made 1.04 `fdatasync` calls per update.
- bbolt made 2.00 `fdatasync` calls per update.
- Badger made 0.02 `fsync` calls per update and wrote through files opened with `O_DSYNC`.

A run of 8,000 updates from 16 threads made 0.12 syncs per update for gologdb and Valkey and 0.14 for etcd.

## Extended Operations

The basic operations are get, put, delete, and an ordered scan, and the extended operations are every other operation of gologdb. The extended runs used 500,000 records of 1 KB under the keys `tenant/<n>/item/<id>`, with 100 tenants of 5,000 items each. Each case ran for 15 seconds at 1 thread and at 64 threads over TLS. The gologdb server ran on an m9g.medium with a load generator of its own, an m9g.large. Each case runs in up to two variants for the same task. The `extended` variant uses gologdb's extended operation. The `plain` variant uses the basic operations alone. Get, put, and delete are one frame in both variants, so the `extended` and `plain` variants are the same operation for them and the tables list one gologdb result.

The bytes are per operation and come from the server's network counters at 1 thread, where "in" is what the server received and "out" is what it sent. The saved column is the `plain` variant's total minus the `extended` variant's total. The `plain` batch reads the item and the counter and writes both, and it gives up the atomicity of the single batch.

| Operation | extended in | extended out | plain in | plain out | Saved against plain |
| --- | --- | --- | --- | --- | --- |
| get | 113 | 1,093 | 113 | 1,093 | 0 |
| multiget | 635 | 15,284 | 2,260 | 16,795 | 3,136 |
| put | 1,108 | 87 | 1,108 | 87 | 0 |
| delete | 102 | 87 | 102 | 87 | 0 |
| exists | 113 | 89 | 113 | 1,093 | 1,004 |
| listkeys | 108 | 3,384 | 197 | 104,072 | 100,777 |
| limit | 160 | 10,454 | 9,074 | 5,197,273 | 5,195,733 |
| reverse | 160 | 10,454 | 9,424 | 5,197,292 | 5,196,102 |
| cursor | 213 | 104,072 | 5,108 | 2,702,736 | 2,603,559 |
| count | 104 | 87 | 209 | 165,512 | 165,530 |
| groupcount | 95 | 2,383 | 34,563 | 16,538,671 | 16,570,756 |
| condget | 113 | 89 | 113 | 1,093 | 1,004 |
| batch | 1,288 | 1,192 | 1,425 | 1,363 | 308 |
| lease | 114 | 87 | 186 | 173 | 158 |
| rangescan | 223 | 104,080 | 382 | 104,208 | 287 |
| rangedelete | 131 | 122 | 469 | 515 | 731 |
| conditionversion | 145 | 99 | 318 | 273 | 347 |
| conditionvalue | 1,149 | 99 | 318 | 1,277 | 347 |
| conditionrange | 170 | 99 | 334 | 3,568 | 3,633 |
| putprevious | 1,108 | 1,100 | 1,221 | 1,180 | 193 |
| deleteprevious | 102 | 1,100 | 213 | 1,180 | 191 |

The next table gives rates in operations per second and latencies in microseconds. A batch at 64 threads can fail its condition, because 64 threads update the same 100 counters at once.

| Operation | Variant | Rate at 1 thread | p50 at 1 thread | p99 at 1 thread | Rate at 64 threads | p50 at 64 threads | p99 at 64 threads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| get | extended | 8,768 | 109 | 175 | 127,111 | 482 | 894 |
| multiget | extended | 5,294 | 180 | 324 | 16,457 | 3,737 | 12,103 |
| multiget | plain | 435 | 2,280 | 2,701 | 6,843 | 8,992 | 20,094 |
| put | extended | 133 | 7,522 | 7,821 | 6,891 | 8,829 | 29,447 |
| delete | extended | 132 | 7,583 | 7,882 | 7,929 | 7,940 | 9,974 |
| exists | extended | 8,904 | 107 | 178 | 149,178 | 411 | 752 |
| exists | plain | 8,703 | 111 | 159 | 126,625 | 482 | 847 |
| listkeys | extended | 7,426 | 118 | 237 | 36,503 | 980 | 9,390 |
| listkeys | plain | 2,273 | 381 | 638 | 6,423 | 9,323 | 26,212 |
| limit | extended | 6,537 | 138 | 334 | 47,449 | 1,199 | 7,403 |
| limit | plain | 43 | 16,542 | 55,805 | 75 | 827,096 | 1,623,042 |
| reverse | extended | 6,812 | 137 | 302 | 45,439 | 1,258 | 7,562 |
| reverse | plain | 44 | 15,931 | 52,826 | 76 | 811,429 | 1,631,682 |
| cursor | extended | 2,411 | 378 | 749 | 6,307 | 9,470 | 26,872 |
| cursor | plain | 80 | 6,788 | 35,066 | 118 | 507,187 | 1,124,398 |
| count | extended | 5,284 | 188 | 235 | 12,547 | 5,055 | 10,305 |
| count | plain | 799 | 773 | 5,846 | 1,110 | 48,256 | 124,455 |
| groupcount | extended | 98 | 10,186 | 11,764 | 98 | 633,172 | 1,291,352 |
| groupcount | plain | 7 | 150,134 | 200,390 | 14 | 4,122,459 | 6,395,662 |
| condget | extended | 9,116 | 107 | 143 | 161,758 | 355 | 660 |
| condget | plain | 8,609 | 111 | 167 | 132,971 | 471 | 827 |
| batch | extended | 128 | 7,808 | 8,101 | 6,336 | 9,567 | 31,533 |
| batch | plain | 66 | 15,229 | 15,573 | 3,469 | 17,833 | 44,239 |
| lease | extended | 134 | 7,461 | 7,727 | 7,914 | 8,020 | 8,479 |
| lease | plain | 178 | 7,597 | 7,899 | 66,554 | 272 | 12,044 |
| rangescan | extended | 2,419 | 373 | 690 | 6,382 | 9,363 | 26,530 |
| rangescan | plain | 1,544 | 659 | 1,220 | 5,965 | 9,685 | 26,100 |
| rangedelete | extended | 133 | 7,487 | 7,776 | 6,642 | 9,109 | 29,983 |
| rangedelete | plain | 126 | 7,932 | 8,253 | 6,201 | 9,354 | 35,124 |
| conditionversion | extended | 132 | 7,595 | 7,879 | 7,685 | 8,209 | 9,308 |
| conditionversion | plain | 122 | 8,234 | 8,510 | 7,125 | 8,857 | 9,561 |
| conditionvalue | extended | 133 | 7,491 | 7,827 | 7,416 | 8,344 | 28,406 |
| conditionvalue | plain | 127 | 7,857 | 8,144 | 7,037 | 8,927 | 14,223 |
| conditionrange | extended | 134 | 7,471 | 7,738 | 7,447 | 8,471 | 9,270 |
| conditionrange | plain | 125 | 7,882 | 8,466 | 5,872 | 9,621 | 38,342 |
| putprevious | extended | 131 | 7,643 | 7,951 | 6,652 | 9,040 | 30,549 |
| putprevious | plain | 129 | 7,728 | 8,057 | 6,491 | 9,405 | 31,059 |
| deleteprevious | extended | 132 | 7,601 | 7,932 | 7,722 | 8,085 | 12,120 |
| deleteprevious | plain | 131 | 7,599 | 7,894 | 7,500 | 8,376 | 9,682 |
| sequence | extended | 9,086 | 105 | 153 | 249,303 | 217 | 451 |

The operations added by the range, condition, previous-value, and sequence frames run as follows.

- `rangescan` reads 100 entries from the end of one tenant into the start of the next. The `plain` variant makes two scans.
- `rangedelete` removes the 10 keys under one prefix, and each of the 10,000 prefixes goes once. The `plain` variant scans the keys and deletes them in one batch. The 64-thread run of the `extended` variant used up the 100,000 keys in under 2 seconds.
- `conditionversion`, `conditionvalue`, and `conditionrange` each guard a counter increment with one condition inside `Batch`: a held key's version, an item's value, and the absence of any change to 100 keys since a sequence number. The `plain` variant reads what the condition tests, then reads and writes the counter, and gives up the atomicity.
- `putprevious` and `deleteprevious` return the replaced or removed value. The `plain` variant reads the key first.
- `sequence` reads the current sequence number and has one variant, so the bytes table leaves it out. One call sent 79 bytes and received 87 bytes.

## Read Buffers

The server reads each value into its reply and keeps one reply buffer of at most 256 KiB and one frame buffer for each connection (see [Limits](limits.md)). These runs differ from the runs above in setup, so their rates stay apart from those tables.

- The server ran at commit `f4025d5` on an m9g.xlarge, on one processor (`taskset -c 0`) with plain loopback and a data directory on memory-backed storage, so every sync cost nothing. go-ycsb ran on the three other processors, and each run lasted 30 seconds after a load of 500,000 records of ten 100-byte fields.
- Cells use the convention in Setup, with the minimum and maximum of the five runs in parentheses.

| workload, threads | operations per second | p50, µs | p99, µs | bytes allocated per operation | collector's share of the Go runtime's CPU time | peak PSS, MB |
|---|---|---|---|---|---|---|
| C 64 | 129,313 (125,296 to 131,428) | 466 (458 to 481) | 1,011 (994 to 1,051) | 470 | 4.7% (4.6 to 4.7) | 184 (184 to 185) |
| C 256 | 127,335 (123,811 to 131,813) | 1,928 (1,855 to 1,982) | 5,490 (5,271 to 5,675) | 477 | 3.8% (3.7 to 4.1) | 225 (221 to 227) |
| E 64 | 14,301 (14,038 to 14,865) | 4,061 (3,873 to 4,147) | 15,828 (15,543 to 16,095) | 15,728 | 12.1% (11.7 to 12.8) | 264 (261 to 266) |
| E 256 | 13,718 (13,434 to 14,382) | 17,887 (16,991 to 18,319) | 44,159 (42,335 to 45,023) | 16,044 | 10.2% (10.0 to 10.5) | 337 (332 to 340) |

## Synchronous Writes

### Across Two Instances

A primary started with `-synchronous-followers 1` waits for a follower on a second instance before it acknowledges a write, and a primary without the option acknowledges a write once its own commit syncs. The primary and the follower were m9g.medium instances in us-east-2c with a 30 GB gp3 volume each, and an m9g.large load generator wrote 100-byte values from 1, 64, or 256 connections over TLS for 10 seconds. The follower connected over TLS as well, since plain TCP serves loopback only. Each of the five rounds started fresh servers and ran the asynchronous primary at the three connection counts and then the synchronous one, and every cell reports the mean with the minimum and maximum in parentheses. The Ratio column divides the two means of a row, and the last two columns give the median and 99th-percentile latency in milliseconds, asynchronous first.

| Connections | Rate without the follower | Rate with it | Ratio | p50, ms | p99, ms |
| --- | --- | --- | --- | --- | --- |
| 1 | 133 (131 to 134) | 78 (78 to 78) | 0.59 | 7.5 to 12.8 | 7.7 to 13.2 |
| 64 | 7,928 (7,908 to 7,956) | 4,688 (4,672 to 4,704) | 0.59 | 8.1 to 13.6 | 8.4 to 14.0 |
| 256 | 29,074 (28,680 to 29,317) | 15,346 (15,131 to 15,514) | 0.53 | 8.7 to 16.6 | 10.1 to 18.8 |

Every write succeeded in the 30 runs.

### In One Process

`TestMeasureSynchronousWrites` in the server's package runs a primary with and without `-synchronous-followers 1` and a follower of it in the same process, over plain TCP on the loopback interface. The runs used an m9g.large instance with 2 processors. Each cell is one run. Each run wrote 100-byte values for 3 seconds from 1, 64, or 256 connections. The disk rows kept both stores on the instance's ext4 file system on a gp3 volume, and the memory rows kept them on tmpfs, where a sync costs nothing.

| Store location | Connections | Rate without the follower | Rate with it | Ratio |
| --- | --- | --- | --- | --- |
| Disk | 1 | 136 | 79 | 0.58 |
| Disk | 64 | 8,007 | 3,571 | 0.45 |
| Disk | 256 | 26,441 | 13,910 | 0.53 |
| Memory | 1 | 470 | 460 | 0.98 |
| Memory | 64 | 25,022 | 23,396 | 0.94 |
| Memory | 256 | 66,098 | 71,264 | 1.08 |

The median latency at 1 connection rose from 7.4 to 12.7 milliseconds on disk and from 2.1 to 2.2 milliseconds in memory.

The compaction run loaded 64 MiB of 256 KiB values and wrote 1000-byte values from 8 connections while one compaction ran. The 99th-percentile latency of the writes that overlapped the compaction rose from 119 to 279 milliseconds on disk and from 57 to 137 milliseconds in memory (see [Restarts and Compactions](replication.md#restarts-and-compactions)). Between 8 and 16 writes overlapped each compaction.

## Errors

The go-ycsb runs above let in-flight operations finish (go-ycsb's `finishoperations`) and retry Badger conflicts, and they reported zero errors. Without those two settings, go-ycsb counts errors from two sources. The extended runs recorded 5 failed batch conditions for the `extended` variant at 64 threads.

- etcd's workload A counts one error for each thread. The scripts end go-ycsb with a signal, which cancels each thread's in-flight operation with `context canceled`. A run at 1 thread counted 1 such error and a run at 64 threads counted 64.
- Badger's workload A, B, and F runs at 64 threads counted 30 to 41 `Transaction Conflict. Please retry` errors, because the binding's update reads and writes a record in one optimistic transaction and gives up on a conflict. The patch retries on `badger.ErrConflict`.

## Rerunning

`GOLOGDB_MEASURE=1 TMPDIR=DIRECTORY go test -run TestMeasureSynchronousWrites -v .` in the server's package runs the synchronous-write measurements on the directory's file system.

The scripts in `benchmark/scripts` start the instances and run each plan, and `benchmark/results/ycsb.csv`, `benchmark/results/extended.csv`, `benchmark/results/synchronous.csv`, and `benchmark/results/readbuffers.csv` summarize the console results. The go-ycsb bindings are in `benchmark/ycsb`, and `benchmark/go-ycsb.patch` holds the changes to go-ycsb that the runs used. The server and its protocol are documented in [Protocol](protocol.md) and [Credentials](credentials.md).
