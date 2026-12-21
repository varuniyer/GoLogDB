# Benchmarks

## Setup

The benchmark ran on 2026-12-20 against gologdb commit `712b752` over TLS. The server instance was an m9g.medium with 1 processor, 3.8 GB of memory, an ext4 file system on a gp3 volume, Fedora 45's kernel 7.3.9, and SELinux enforcing. A separate m9g.xlarge instance with 4 processors ran go-ycsb against every network server.

The stores were gologdb, PostgreSQL 18.3, etcd 3.7.5, and Valkey 9.1.5 with `appendfsync always`, plus bbolt and Badger (with `sync_writes` on) in process on the server instance. Every rate is in operations per second. Each run loaded 500,000 records of 1 KB and then ran one workload of go-ycsb's A to F for 60 seconds. Each cell is one run, except workload A at 64 threads, which ran three times.

## Network Stores at One Thread

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 264 | 1,761 | 9,098 | 1,951 | 965 | 382 |
| PostgreSQL | 1,749 | 5,815 | 8,671 | 6,174 | 2,725 | 2,389 |
| etcd | 946 | 2,852 | 5,484 | 3,032 | 32 | 1,295 |

At one thread, gologdb's workload A rate is the lowest of the four, and each of its commits takes two syncs of the file (see [Limits](limits.md)). Its workload C rate is above PostgreSQL's and etcd's and below Valkey's.

Valkey's rates at one thread are 686 for workload A, 3,638 for B, 9,457 for C, 3,855 for D, and 973 for F.

## Network Stores at 256 Threads

| Store | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- |
| gologdb | 9,907 | 28,588 | 96,736 | 32,435 | 2,098 | 26,269 |
| PostgreSQL | 18,882 | 27,037 | 29,170 | 28,293 | 7,363 | 20,639 |
| etcd | 9,754 | 14,218 | 34,178 | 13,535 | 33 | 7,701 |

Valkey's rates at 256 threads are 29,019 for workload A, 37,424 for B, 209,083 for C, 37,862 for D, and 32,122 for F. Workload A is lower for gologdb at 256 threads than at 64 threads (13,478), as it is for PostgreSQL (22,095 at 64 threads). It is higher for etcd and Valkey.

## Embedded Stores

bbolt and Badger ran inside the go-ycsb process on the server instance, bypassing the network and TLS. Their rows measure a different path from the network stores' rows, so the rows of this table compare only with each other.

| Store | Threads | A | B | C | D | E | F |
| --- | --- | --- | --- | --- | --- | --- | --- |
| bbolt | 1 | 924 | 8,143 | 358,329 | 8,715 | 5,338 | 1,248 |
| bbolt | 64 | 870 | 8,430 | 348,537 | 7,842 | 6,054 | 1,254 |
| Badger | 1 | 755 | 4,876 | 202,468 | 6,223 | 59 | 1,132 |
| Badger | 64 | 20,737 | 84,059 | 246,089 | 36,975 | 102 | 10,760 |

## Load Speed, Data Size, and Memory

The load inserted 500,000 records with 64 threads. The data sizes are disk use, and the memory column is the peak memory of the server. The embedded rows give the peak memory of the go-ycsb process. PostgreSQL's shared buffers count as shared memory, and etcd's figure includes 2,264 MiB of file cache.

| Store | Inserts per second | Data after the load, MiB | Data at the end, MiB | Peak memory, MiB |
| --- | --- | --- | --- | --- |
| gologdb | 7,193 | 530 | 2,301 | 457 |
| PostgreSQL | 18,065 | 1,260 | 5,169 | 43 |
| etcd | 5,956 | 1,611 | 4,368 | 2,665 |
| Valkey | 9,467 | 544 | 1,042 | 948 |
| bbolt | 392 | 936 | 1,252 | 1,266 |
| Badger | 10,494 | 577 | 5,216 | 2,733 |

The memory and log space that gologdb's server takes are in [Limits](limits.md).

## Syncs per Acknowledged Update

A run of 500 updates from one thread counted the server's sync calls. bbolt's run held 300 updates.

- gologdb made 2.00 `fsync` calls per update, with a mean of 2.65 ms each.
- PostgreSQL made 1.00 `fdatasync` call per update, with a mean of 0.91 ms.
- Valkey made 1.00 `fdatasync` call per update, with a mean of 2.67 ms.
- etcd made 1.04 `fdatasync` calls per update.
- bbolt made 2.00 `fdatasync` calls per update.
- Badger made 0.02 `fsync` calls per update and wrote through files opened with `O_DSYNC`.

A run of 8,000 updates from 16 threads made 0.12 syncs per update for gologdb and Valkey, 0.15 for PostgreSQL, and 0.14 for etcd.

## Bytes on the Wire

The server's network counters over a run of fixed length gave the bytes that the server sent to the client for each operation.

| Store | Workload C, 50,000 reads | Workload E, 10,000 operations |
| --- | --- | --- |
| gologdb | 1,143 | 52,448 |
| PostgreSQL | 1,124 | 50,494 |
| etcd | 1,620 | 74,013 |

Valkey sent 1,137 bytes per read in workload C.

## Errors

go-ycsb counted errors in some runs. etcd's workload A runs counted 1, 16, 64, and 256 errors at 1, 16, 64, and 256 threads. PostgreSQL's runs at 64 and 256 threads of workload E counted 47 and 180 errors. Badger counted 85 errors at 64 threads in workload A, 40 in B, and 13 in F. gologdb and bbolt counted none. The tables report the operations per second that go-ycsb printed, whatever its error count.

## Spread of Workload A at 64 Threads

Three runs gave these rates in operations per second. The spread is the difference between the highest and lowest run as a percentage of the mean.

| Store | Run 1 | Run 2 | Run 3 | Spread |
| --- | --- | --- | --- | --- |
| gologdb | 13,478 | 13,545 | 13,508 | 0.5% |
| PostgreSQL | 22,095 | 21,507 | 22,158 | 3.0% |
| etcd | 6,266 | 6,289 | 6,276 | 0.4% |
| Valkey | 10,158 | 10,399 | 10,160 | 2.3% |
| bbolt | 870 | 848 | 830 | 4.7% |
| Badger | 20,737 | 20,797 | 20,707 | 0.4% |

## Rerunning

The scripts in `benchmark/scripts` time each run for 30 seconds from a load generator with 8 processors. The go-ycsb binding for gologdb is in `benchmark/ycsb/gologdb`, and `benchmark/go-ycsb.patch` holds the changes to go-ycsb that the runs used. The server and its protocol are documented in [Protocol](protocol.md) and [Credentials](credentials.md).

## Scope

The numbers cover go-ycsb's workloads A to F on a server with one processor, which exercise single-key reads, updates, inserts, short scans, and read-modify-writes (see [Operations](operations.md)).
