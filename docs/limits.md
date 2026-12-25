# Limits

## Store

- Memory follows the bounds below, and apart from the free list it stays bounded regardless of the number of keys. The store keeps up to `-cache-bytes` of decoded tree nodes and the changes since the last checkpoint, which `-checkpoint-bytes` bounds (see [Checkpoints](format.md#checkpoints), and [Server](server.md) for the defaults). The frozen changes of a running checkpoint are held beside the new ones.
- The free list is in memory, 4 bytes a free page, and each checkpoint writes it whole with the deleted-key table.
- `Open` replays the log after the last checkpoint, so its time grows with that log, which is bounded near twice `-checkpoint-bytes`. `Close` leaves the log for the next open.
- Each commit costs two syncs of the log (see [File Formats and Recovery](format.md)), whatever the number of changes it holds (see [Operations](operations.md)).
- A checkpoint rewrites each leaf that holds a change, and its inner nodes, so random writes cost a leaf and its share of the inner nodes for each changed key.
- A range condition reads the leaves of its range. The first count that meets a changed key costs one lookup for it, beyond the nodes that the count reads (see [Operations](operations.md)).
- A read that runs across checkpoints keeps the pages that they replace from reuse, so the tree's file can grow by them.
- Value files take up to about twice the bytes of the live large values, and more until the next checkpoint collects them (see [File Formats and Recovery](format.md)). A file with less than 32 MiB of live values is small. A checkpoint merges the small files once they hold 64 MiB of live values together or number more than 100, within the checkpoint's bound. The store keeps each value file that it reads open, one descriptor each.
- A damaged page fails every read that reaches it, so a damaged inner node fails the reads of every key under it.
- A read of a value walks the tree from its root, reading the nodes that the cache lacks, and inflates a compressed value. A value in a value file takes one read. The store keeps each dictionary in memory after its first read.
- A commit's record is built in memory before it is written.
- A backup holds a read buffer of 1 MiB, a write buffer of 1 MiB, and one commit's records in memory at a time. It then verifies the copy, and that verification, like `gologdb verify`, holds a byte for each page, an entry for each large value, and an entry for each key that the log changes. A backup is as large as the tree, the value files, and the log after the checkpoint (see [Backup](backup.md)).
- The deleted-key table holds the newest 100,000 deletes, and a range condition scans at most 1,000,000 keys and table entries together, which are the limits of [Conditions on a Range](operations.md#conditions-on-a-range).
- The store runs on systems that have `flock`, which `Open` takes from Go's `syscall` package.

## Server

Each of these limits is a constant of the server, apart from the sizes of the two semaphores, which flags set.

- The server holds at most 4,096 connections. Past that number a new connection waits unaccepted until another connection ends.
- A connection has 10 seconds from its accept to complete the first frame and read the reply, the TLS handshake included.
- The server ends a connection 5 minutes after its last complete request frame or transfer under a semaphore. A reply that the client leaves unread for 5 minutes also ends the connection.
- A stream reply holds at most 8 MiB of the log or of a checkpoint's image, or one record of the log when that record is longer, and at most 4 stream reads run at once.
- A replica reads a stream reply of at most 128 MiB.
- The first frame's body is at most 4,096 bytes, and a request frame's body is at most 64 MiB. The server compares a frame's length with the cap before it allocates memory for the body, and a body of at most 256 KiB takes memory as it arrives.
- A request frame over 256 KiB takes its length from a semaphore of `-request-semaphore-bytes`, in units of 1 MiB, after its first 256 KiB arrived, and holds it until its reply is written. The server then allocates the whole body. A frame that finds too little left in the semaphore waits, and frames of at most 256 KiB pass it by.
- A scan, a range scan, and a multi-get take 8 MiB from a second semaphore, of `-reply-semaphore-bytes`, before they build their reply, so at its default at most 16 build at once. A reply of at most 256 KiB returns its share before the server writes it. A longer reply keeps up to 8 MiB until it is written.
- Each 1 MiB of a request frame over 256 KiB must arrive within 10 seconds, and each 1 MiB of a scan or multi-get reply over 256 KiB must leave within 10 seconds, or the connection ends. Each semaphore admits frames in the order in which they ask.
- A range delete removes at most 100,000 keys, and its reply says whether the range holds more.
- A transaction names at most 10,000 conditions for keys and at most 16 conditions for ranges, and the reply is Invalid for more. The reply is Invalid too when its range conditions scan more keys than the store's scan limit, and Refused when a condition finds a change before the limit.
- A condition for a value counts toward the 10,000 conditions for keys.
- The previous values that the writes of operations 12 and 13 return in one commit hold at most 16 MiB together. A write that would take the commit past that is Invalid and changes nothing, except the first write of a commit that returns a value, which always succeeds. A client that receives Invalid sends the write again, and operation 13 returns its Invalid on the same terms as operation 12.
- A project that deletes many keys moves the minimum accepted sequence for every project, because the deleted-key table is the store's.
- The reply caps on this page count the bytes of values as the client sees them, so a compressed value counts at its size before compression.
- The entries of a scan's or a range scan's reply stop at the first entry that brings them to 8 MiB, and so do the answers of a multi-get's reply, so such a reply exceeds 8 MiB by at most one entry. A grouped count's reply holds every group.

A primary that waits for replicas holds one write's connection for each waiting write, so the waiting writes number at most the connections (see [Replication](replication.md#synchronous-mode)).

## Memory and Disk Space

The server leaves the Go runtime's memory limit at its default, which is unlimited. The cache and the changes in memory are bounded as [Store](#store) states, the Go heap grows to about twice its live size before a collection, and `GOMEMLIMIT` lowers that peak at a cost in throughput. An operator on a machine with little memory sets `-cache-bytes` and `-checkpoint-bytes` to fit it.

Each connection keeps the buffer that held its last read reply, up to 256 KiB, for the next read reply, and one buffer for the frames of read requests of at most 64 KiB. The buffers of 4,096 connections hold at most about 1 GiB and 256 MiB. [Server](#server) states the semaphores for larger requests and of scan and multi-get replies.

The data directory holds the tree, the value files, the log after the checkpoint, and up to `-log-retain-bytes` of earlier log, plus the segments that a lagging connected replica has still to read. A replica that copies a checkpoint also holds the copy until it finishes.
