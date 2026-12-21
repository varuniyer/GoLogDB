# Benchmarks

## Setup

The runs happened on 2026-12-20 and 2026-12-21 with go-ycsb v1.0.3 on Fedora 45's kernel 7.3.9 with SELinux enforcing. Every server instance was an m9g.medium with 1 processor and 3.8 GB of memory, except the four-processor runs, which used an m9g.xlarge. Each store kept its data on an ext4 file system on a 30 GB gp3 volume. Each run loaded 500,000 records of 1 KB through 64 threads, and every rate in this page is in operations per second.

The matched settings of the network stores are these.

- The stores are gologdb, etcd 3.7.5, and Valkey 9.1.5, and Valkey runs with `appendfsync always`.
- Each server listens over TLS with a P-256 certificate from a per-instance certificate authority, and each client verifies the certificate against that authority. Every program uses its own default TLS version and cipher suites.
- Every acknowledged write reached the disk. gologdb commits through a group-commit window of 2 milliseconds, etcd syncs its write-ahead log by default, and Valkey syncs on every write.
- The load generator was an m9g.2xlarge with 8 processors in us-east-2c, and the servers were in us-east-2a. One go-ycsb process drove each server, and the drivers ran at the same time on the one load generator. Its CPU stayed at or below 25 percent in every run of these three stores.
- Each server started with a fresh load and ran five rounds. A round ran workloads A, B, C, F, D, and E in turn, each at 1 thread and then at 64 threads for 30 seconds. Every table reports the mean of the five rounds, and the spread is the highest minus the lowest round as a percentage of the mean. The minimum and maximum of each cell are in `benchmark/results/ycsb.csv`.

## Network Key-Value Stores

The workload E results list gologdb and etcd, because go-ycsb's Redis binding returns `scan is not supported` from `Scan` (`db/redis/db.go`, line 107).

### One Thread

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 222 | 946 | 2,135 | 740 | 288 |
| etcd | 466 | 742 | 817 | 762 | 558 |
| Valkey | 426 | 883 | 1,005 | 878 | 520 |

Workload E reached 516 for gologdb and 40 for etcd. The first round of gologdb's workloads B and C measured a median latency near 135 microseconds, and rounds 2 to 5 measured one near 1 millisecond. Those two latencies coincide with the spreads of 118.6 and 271.0 percent in the spread table.

### 64 Threads

| Store | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- |
| gologdb | 10,848 | 30,676 | 53,254 | 32,906 | 11,922 |
| etcd | 4,235 | 6,447 | 14,049 | 8,240 | 4,670 |
| Valkey | 10,231 | 12,891 | 54,855 | 12,970 | 10,066 |

Workload E reached 1,920 for gologdb and 48 for etcd.

### Spread

| Store | Threads | A | B | C | D | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 1 | 19.4% | 118.6% | 271.0% | 7.2% | 1.9% |
| etcd | 1 | 16.1% | 27.4% | 26.0% | 22.5% | 17.3% |
| Valkey | 1 | 7.4% | 15.5% | 15.4% | 15.5% | 9.7% |
| gologdb | 64 | 31.7% | 30.5% | 6.6% | 6.1% | 6.6% |
| etcd | 64 | 93.1% | 76.7% | 134.2% | 44.4% | 66.2% |
| Valkey | 64 | 2.8% | 5.0% | 14.0% | 4.3% | 24.4% |

Workload E's spread was 21.9 percent at 1 thread and 8.3 percent at 64 threads for gologdb, and 31.7 and 32.8 percent for etcd. The five rounds of gologdb's workload A at 64 threads gave 13,485, 10,227, 10,259, 10,217, and 10,050.

### Load Speed

| Store | Inserts per second |
| --- | --- |
| gologdb | 7,090 |
| etcd | 2,000 |
| Valkey | 9,545 |

### Four Processors

An m9g.xlarge server with 4 processors ran workloads A, B, C, D, and F at 64 threads, three rounds each on a fresh load. The load generator sat in us-east-2a with the servers, so these rates compare only with each other. gologdb's load generator had 8 processors and the other two had 4. The second table gives the load generator's highest CPU of the three rounds.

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
- The SQLite rows use go-ycsb's SQLite binding as a labeled reference, with the WAL journal mode, `synchronous=FULL`, and one connection.

### One Thread

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 268 | 2,631 | 108,864 | 2,657 | 1,571 | 405 |
| bbolt | 167 | 1,655 | 321,758 | 1,614 | 1,444 | 248 |
| Badger | 652 | 2,922 | 4,486 | 5,099 | 35 | 1,012 |
| Pebble | 755 | 6,574 | 68,218 | 7,279 | 3,861 | 1,141 |
| SQLite | 2,000 | 14,056 | 41,014 | 13,973 | 3,004 | 2,988 |

### 64 Threads

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 13,905 | 41,924 | 146,929 | 54,579 | 3,946 | 19,734 |
| bbolt | 2,236 | 21,985 | 325,418 | 85,707 | 12,150 | 3,340 |
| Badger | 10,528 | 43,817 | 83,391 | 56,593 | 655 | 17,766 |
| Pebble | 18,529 | 28,004 | 77,767 | 47,320 | 7,387 | 22,206 |
| SQLite | 2,012 | 13,917 | 40,213 | 13,754 | 2,816 | 3,003 |

### Spread

| Store | Threads | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- | --- |
| gologdb | 1 | 4.4% | 7.3% | 56.2% | 5.4% | 10.8% | 1.7% |
| bbolt | 1 | 4.4% | 5.1% | 2.7% | 6.9% | 7.4% | 2.4% |
| Badger | 1 | 3.9% | 14.2% | 18.7% | 23.5% | 62.1% | 1.8% |
| Pebble | 1 | 2.3% | 2.0% | 2.1% | 3.3% | 1.6% | 0.9% |
| SQLite | 1 | 5.3% | 1.7% | 1.4% | 0.9% | 1.0% | 7.8% |
| gologdb | 64 | 8.4% | 54.0% | 9.7% | 3.0% | 21.6% | 9.1% |
| bbolt | 64 | 6.3% | 6.9% | 6.6% | 1.5% | 2.5% | 7.7% |
| Badger | 64 | 165.9% | 306.9% | 287.8% | 327.5% | 445.5% | 141.7% |
| Pebble | 64 | 5.9% | 23.2% | 27.1% | 23.4% | 12.9% | 18.1% |
| SQLite | 64 | 5.5% | 3.1% | 0.6% | 1.0% | 1.6% | 8.1% |

Badger's rates fell across the five rounds. Its workload C rate at 64 threads fell from 245,891 in round 1 to 5,898 in round 5, and the server's I/O wait read 93 to 95 percent from round 3.

### Load Speed

| Store | Inserts per second |
| --- | --- |
| gologdb | 6,990 |
| bbolt | 4,173 |
| Badger | 10,427 |
| Pebble | 22,742 |
| SQLite | 986 |

### gologdb In-Process and over TLS

The in-process row runs go-ycsb on the server's one processor, and the TLS row runs it on a separate load generator.

| Path | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| In-process | 13,905 | 41,924 | 146,929 | 54,579 | 3,946 | 19,734 |
| Over TLS | 10,848 | 30,676 | 53,254 | 32,906 | 1,920 | 11,922 |

## Syncs per Acknowledged Update

A run of 500 updates from one thread counted the server's sync calls. bbolt's run held 300 updates.

- gologdb made 2.00 `fsync` calls per update, with a mean of 2.65 ms each.
- Valkey made 1.00 `fdatasync` call per update, with a mean of 2.67 ms.
- etcd made 1.04 `fdatasync` calls per update.
- bbolt made 2.00 `fdatasync` calls per update.
- Badger made 0.02 `fsync` calls per update and wrote through files opened with `O_DSYNC`.

A run of 8,000 updates from 16 threads made 0.12 syncs per update for gologdb and Valkey and 0.14 for etcd.

## Tier 2 Operations

The tier 2 runs used 500,000 records of 1 KB under the keys `tenant/<n>/item/<id>`, with 100 tenants of 5,000 items each. Each case ran for 15 seconds at 1 thread and at 64 threads over TLS. The gologdb server and the PostgreSQL server each ran on an m9g.medium with a load generator of its own, an m9g.large in us-east-2a. Each case runs in up to three ways for the same task. The `tier2` way uses gologdb's tier 2 operation. The `plain` way uses gologdb's get, put, and scan alone. The `pg` way is the natural SQL statement on a PostgreSQL server with `synchronous_commit` on, the same TLS, and a table of key, value, and version. Get, put, and delete are one frame in every way, so the `tier2` and `plain` ways are the same operation for them and the tables list one gologdb result.

The bytes are per operation and come from the server's network counters at 1 thread, where "in" is what the server received and "out" is what it sent. The saved columns are the baseline's total minus the `tier2` way's total. The `plain` batch reads the item and the counter and writes both, and it gives up the atomicity of the single batch.

| Operation | tier2 in | tier2 out | plain in | plain out | pg in | pg out | Saved against plain | Saved against pg |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| get | 113 | 1,093 | 113 | 1,093 | 191 | 1,122 | 0 | 107 |
| multiget | 635 | 15,284 | 2,260 | 16,795 | 744 | 15,894 | 3,136 | 719 |
| put | 1,108 | 87 | 1,108 | 87 | 1,200 | 104 | 0 | 109 |
| delete | 102 | 87 | 102 | 87 | 192 | 104 | 0 | 107 |
| exists | 113 | 89 | 113 | 1,093 | 189 | 111 | 1,004 | 98 |
| listkeys | 108 | 3,384 | 210 | 104,072 | 206 | 3,301 | 100,790 | 15 |
| limit | 160 | 10,454 | 9,871 | 5,197,283 | 262 | 10,654 | 5,196,540 | 302 |
| reverse | 160 | 10,454 | 10,045 | 5,197,312 | 262 | 10,654 | 5,196,743 | 302 |
| cursor | 222 | 104,072 | 4,521 | 2,702,709 | 320 | 105,385 | 2,602,936 | 1,411 |
| count | 104 | 87 | 258 | 165,512 | 206 | 118 | 165,579 | 133 |
| groupcount | 95 | 2,383 | 34,088 | 16,538,652 | 164 | 3,553 | 16,570,262 | 1,239 |
| condget | 113 | 89 | 113 | 1,093 | 205 | 99 | 1,004 | 102 |
| batch | 1,288 | 1,192 | 1,425 | 1,363 | 1,758 | 509 | 308 | -213 |
| lease | 114 | 87 | 185 | 172 | 193 | 118 | 156 | 110 |

The next table gives rates in operations per second and latencies in microseconds. A batch at 64 threads can fail its condition, because 64 threads update the same 100 counters at once.

| Operation | Way | Rate at 1 thread | p50 at 1 thread | p99 at 1 thread | Rate at 64 threads | p50 at 64 threads | p99 at 64 threads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| get | tier2 | 8,888 | 109 | 152 | 102,320 | 529 | 4,419 |
| get | pg | 8,409 | 117 | 144 | 28,139 | 2,190 | 5,036 |
| multiget | tier2 | 4,075 | 195 | 1,123 | 7,889 | 6,151 | 25,523 |
| multiget | plain | 477 | 2,063 | 2,998 | 5,614 | 10,005 | 25,969 |
| multiget | pg | 5,586 | 176 | 216 | 10,825 | 5,579 | 16,241 |
| put | tier2 | 133 | 7,506 | 7,731 | 6,913 | 8,805 | 29,672 |
| put | pg | 1,020 | 1,011 | 1,142 | 15,973 | 3,906 | 6,628 |
| delete | tier2 | 134 | 7,466 | 7,626 | 8,031 | 7,861 | 8,220 |
| delete | pg | 993 | 1,006 | 1,288 | 18,540 | 3,398 | 5,600 |
| exists | tier2 | 9,504 | 100 | 200 | 145,794 | 407 | 1,694 |
| exists | plain | 9,200 | 102 | 151 | 101,348 | 535 | 4,667 |
| exists | pg | 9,118 | 107 | 139 | 28,067 | 2,211 | 4,917 |
| listkeys | tier2 | 7,268 | 115 | 267 | 26,004 | 1,175 | 11,654 |
| listkeys | plain | 1,162 | 444 | 3,835 | 2,281 | 23,190 | 69,951 |
| listkeys | pg | 7,419 | 132 | 206 | 21,885 | 2,825 | 6,611 |
| limit | tier2 | 5,145 | 149 | 721 | 15,471 | 2,323 | 17,842 |
| limit | plain | 37 | 26,321 | 57,816 | 66 | 907,840 | 1,577,586 |
| limit | pg | 5,883 | 161 | 228 | 21,013 | 2,931 | 7,208 |
| reverse | tier2 | 5,477 | 139 | 732 | 14,963 | 2,418 | 18,207 |
| reverse | plain | 36 | 24,802 | 60,764 | 65 | 932,982 | 1,627,325 |
| reverse | pg | 5,886 | 168 | 198 | 21,032 | 2,928 | 7,224 |
| cursor | tier2 | 1,121 | 459 | 3,649 | 2,229 | 23,807 | 70,517 |
| cursor | plain | 70 | 8,589 | 34,382 | 105 | 532,394 | 1,436,880 |
| cursor | pg | 3,391 | 278 | 465 | 6,195 | 9,634 | 29,606 |
| count | tier2 | 4,820 | 208 | 244 | 13,804 | 4,607 | 9,417 |
| count | plain | 567 | 755 | 19,591 | 859 | 79,084 | 109,688 |
| count | pg | 2,375 | 426 | 457 | 2,720 | 18,583 | 49,834 |
| groupcount | tier2 | 114 | 8,652 | 10,251 | 115 | 558,410 | 596,355 |
| groupcount | plain | 7 | 138,626 | 186,136 | 15 | 4,016,114 | 6,094,068 |
| groupcount | pg | 13 | 78,387 | 80,263 | 13 | 5,032,874 | 5,101,503 |
| condget | tier2 | 10,375 | 90 | 143 | 156,437 | 354 | 1,235 |
| condget | plain | 8,556 | 109 | 157 | 106,174 | 486 | 4,534 |
| condget | pg | 9,519 | 97 | 139 | 30,941 | 1,996 | 4,386 |
| batch | tier2 | 128 | 7,715 | 8,195 | 6,264 | 9,547 | 35,985 |
| batch | plain | 65 | 15,462 | 15,794 | 3,444 | 17,818 | 47,872 |
| batch | pg | 692 | 1,480 | 1,625 | 5,286 | 11,069 | 24,064 |
| lease | tier2 | 134 | 7,469 | 7,659 | 7,998 | 7,942 | 8,284 |
| lease | plain | 184 | 7,517 | 7,744 | 51,195 | 289 | 12,723 |
| lease | pg | 986 | 1,011 | 1,122 | 25,221 | 2,186 | 9,069 |

## Errors

The go-ycsb runs above let in-flight operations finish (go-ycsb's `finishoperations`) and retry Badger conflicts, and they reported zero errors. Without those two settings, go-ycsb counts errors from three sources. The tier 2 runs recorded 5 failed batch conditions for the `tier2` way and 8 for the `pg` way at 64 threads.

- etcd's workload A counts one error for each thread. The scripts end go-ycsb with a signal, which cancels each thread's in-flight operation with `context canceled`. A run at 1 thread counted 1 such error and a run at 64 threads counted 64.
- PostgreSQL's workload E runs counted 56 errors at 64 threads and 211 at 256 threads, all `context canceled` for the same reason.
- Badger's workload A, B, and F runs at 64 threads counted 30 to 41 `Transaction Conflict. Please retry` errors, because the binding's update reads and writes a record in one optimistic transaction and gives up on a conflict. The patch retries on `badger.ErrConflict`.

## Rerunning

The scripts in `benchmark/scripts` start the instances and run each plan, and `benchmark/results/ycsb.csv` and `benchmark/results/tier2.csv` summarize the console results. The go-ycsb bindings are in `benchmark/ycsb`, and `benchmark/go-ycsb.patch` holds the changes to go-ycsb that the runs used. The server and its protocol are documented in [Protocol](protocol.md) and [Credentials](credentials.md).
