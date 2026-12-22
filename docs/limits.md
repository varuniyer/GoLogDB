# Limits

## Store

- The index holds every key in memory with its value's place, so memory grows with the number of keys and their lengths. Values stay on the disk.
- `Open` reads the index file and the part of the segment after the position that the index file covers, so its time grows with the number of keys and with the segment's growth since the last index file. Without an index file it reads the whole segment, so its time grows with the segment's size. With 25-byte random keys and 16-byte values on 2 processors, an `Open` from an index file took 95 ms at 1 million keys and 0.52 s at 5 million, and an `Open` that replays the whole segment took 2.4 s and 24 s.
- An index file takes about 28.5 bytes a key for 25-byte random keys. The store writes it while it holds the commit lock, as a compaction does, so commits wait for the write and the sync, which took 0.29 s at 1 million keys and 1.5 s at 5 million.
- Each commit costs two syncs of the file (see [Log Format and Replay](format.md)), whatever the number of changes it holds (see [Operations](operations.md)).
- A compaction copies every live value, and commits wait until it ends. Reads run beside a compaction until it replaces the segment.
- A read of a value is one positioned read of the file and one checksum, and one inflation for a compressed value. The store keeps each dictionary in memory after its first read.
- A commit's record is built in memory before it is written.
- A backup holds a read buffer of 1 MiB, a write buffer of 1 MiB, and one record in memory at a time, and its file is as large as the segment through its last marker (see [Backup](backup.md)).
- The deleted-key table holds the newest 100,000 deletes, and a range condition scans at most 1,000,000 keys of the index and the table together, which are the limits of [Conditions on a Range](operations.md#conditions-on-a-range).
- The store runs on systems that have `flock`, which `Open` takes from Go's `syscall` package.

## Server

Each of these limits is a constant of the server.

- The server holds at most 4,096 connections. Past that number a new connection waits unaccepted until another connection ends.
- A connection has 10 seconds from its accept to complete the first frame and read the reply, the TLS handshake included.
- The server ends a connection 5 minutes after its last complete request frame. A reply that the client leaves unread for 5 minutes also ends the connection.
- A stream reply holds at most 8 MiB of the log, or one record when that record is longer, and at most 4 stream reads run at once.
- A follower reads a stream reply of at most 128 MiB.
- The first frame's body is at most 4,096 bytes, and a request frame's body is at most 64 MiB. The server compares a frame's length with the cap before it allocates memory for the body, and it allocates as the body's bytes arrive.
- A range delete removes at most 100,000 keys, and its reply says whether the range holds more.
- A transaction names at most 10,000 conditions for keys and at most 16 conditions for ranges, and the reply is Invalid for more. The reply is Invalid too when its range conditions scan more keys than the store's scan limit, and Refused when a condition finds a change before the limit.
- A condition for a value counts toward the 10,000 conditions for keys.
- The previous values that the writes of operations 12 and 13 return in one commit hold at most 16 MiB together. A write that would take the commit past that is Invalid and changes nothing, except the first write of a commit that returns a value, which always succeeds. A client that receives Invalid sends the write again, and operation 13 returns its Invalid on the same terms as operation 12.
- A project that deletes many keys moves the minimum accepted sequence for every project, because the deleted-key table is the store's.
- The reply caps on this page count the bytes of values as the client sees them, so a compressed value counts at its size before compression.
- The entries of a scan's or a range scan's reply stop at the first entry that brings them to 8 MiB, and so do the answers of a multi-get's reply, so such a reply exceeds 8 MiB by at most one entry. A grouped count's reply holds every group.

A primary that waits for followers holds one write's connection for each waiting write, so the waiting writes number at most the connections (see [Replication](replication.md#synchronous-mode)).

## Memory and Log Space

The server leaves the Go runtime's memory limit at its default, which is unlimited, and the numbers here come from one set of measurements. They ran on one processor with a plain loopback server whose data directory was on memory-backed storage, under go-ycsb's workloads A to F over 500,000 records of 1 KB. The server held 64 to 256 concurrent connections in the heavy phases.

- The index holds one node per key, about 135 bytes a node. A store of 500,000 records of 1 KB has a live heap of about 70 MB, and the process takes about 90 MB of proportional set size once the Go runtime has returned its free memory.
- Under 64 to 256 concurrent connections, the heap grew by 250 to 330 MB before a collection ran. The collector's trace in one run showed 136 to 187 MB of live heap after each collection, against an index of 70 to 105 MB, with heap goals of about twice that live heap.
- The process held about 150 MB after the load and 280 to 300 MB at the end of 256-thread update phases. It peaked at about 470 MB once 300,000 inserted records had raised the index to 780,000 nodes and short scans had allocated and freed many objects on the heap. An EC2 m9g.medium run with TLS peaked at 468 MB.
- Memory stayed flat across ten rounds of workload A at 256 threads on one server, which ended at 280 to 299 MB each, and updates leave the index's node count unchanged.
- Each connection keeps the buffer that held its last read reply, up to 256 KiB, for the next read reply, and drops a larger one after it sends the reply. The buffers of 4,096 connections hold at most about 1 GiB.
- Each connection keeps one buffer for the frames of read requests of at most 64 KiB, which the next read request reuses. The buffers of 4,096 connections hold at most 256 MiB.
- A compaction adds a temporary 70 to 110 MB while it runs.
- The deleted-key table held 14 MB of heap at its cap of 100,000 entries with keys of 20 bytes, measured as the heap's growth after a collection in one run.
- Setting `GOMEMLIMIT=256MiB` in the server's environment lowered the peak to 280 MB at a throughput cost of about 12% on one insert workload and 30 to 50% on scans. Setting `GOGC=50` lowered it to 412 MB at a cost of 10 to 15% on every workload. The throughput figures are relative costs.

The log's space use is separate from memory. The segment's due size for a compaction is set by constants in `store/compaction.go` (see [Compaction](operations.md#compaction)), so the data directory can reach about four times its live data before a compaction shrinks it.
