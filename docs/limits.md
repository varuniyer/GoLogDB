# Limits

## Store

- The index holds every key and value in memory, so memory grows with the data.
- `Open` reads the whole segment, so its time grows with the segment's size. With 25-byte random keys and 16-byte values on 2 processors, an `Open` took 2.4 s at 1 million keys and 24 s at 5 million.
- Each commit costs two syncs of the file (see [Log Format and Replay](format.md)), whatever the number of changes it holds (see [Operations](operations.md)).
- A read of a value is one copy from memory, and one inflation for a compressed value. The store keeps each dictionary in memory after its first read.
- A commit's record is built in memory before it is written.
- A backup holds a read buffer of 1 MiB, a write buffer of 1 MiB, and one commit's records in memory at a time. It then verifies the copy, and that verification, like `gologdb verify`, holds a byte for each page, an entry for each large value, and an entry for each key that the log changes. A backup is as large as the tree, the value files, and the log after the checkpoint (see [Backup](backup.md)).
- The deleted-key table holds the newest 100,000 deletes, and a range condition scans at most 1,000,000 keys of the index and the table together, which are the limits of [Conditions on a Range](operations.md#conditions-on-a-range).
- The store runs on systems that have `flock`, which `Open` takes from Go's `syscall` package.

## Server

Each of these limits is a constant of the server.

- The server holds at most 4,096 connections. Past that number a new connection waits unaccepted until another connection ends.
- A connection has 10 seconds from its accept to complete the first frame and read the reply, the TLS handshake included.
- The server ends a connection 5 minutes after its last complete request frame. A reply that the client leaves unread for 5 minutes also ends the connection.
- A stream reply holds at most 8 MiB of the log or of a checkpoint's image, or one record of the log when that record is longer, and at most 4 stream reads run at once.
- A replica reads a stream reply of at most 128 MiB.
- The first frame's body is at most 4,096 bytes, and a request frame's body is at most 64 MiB. The server compares a frame's length with the cap before it allocates memory for the body, and it allocates as the body's bytes arrive.
- A range delete removes at most 100,000 keys, and its reply says whether the range holds more.
- A transaction names at most 10,000 conditions for keys and at most 16 conditions for ranges, and the reply is Invalid for more. The reply is Invalid too when its range conditions scan more keys than the store's scan limit, and Refused when a condition finds a change before the limit.
- A condition for a value counts toward the 10,000 conditions for keys.
- The previous values that the writes of operations 12 and 13 return in one commit hold at most 16 MiB together. A write that would take the commit past that is Invalid and changes nothing, except the first write of a commit that returns a value, which always succeeds. A client that receives Invalid sends the write again, and operation 13 returns its Invalid on the same terms as operation 12.
- A project that deletes many keys moves the minimum accepted sequence for every project, because the deleted-key table is the store's.
- The reply caps on this page count the bytes of values as the client sees them, so a compressed value counts at its size before compression.
- The entries of a scan's or a range scan's reply stop at the first entry that brings them to 8 MiB, and so do the answers of a multi-get's reply, so such a reply exceeds 8 MiB by at most one entry. A grouped count's reply holds every group.

A primary that waits for replicas holds one write's connection for each waiting write, so the waiting writes number at most the connections (see [Replication](replication.md#synchronous-mode)).

## Memory and Log Space

- Each connection keeps the buffer that held its last read reply, up to 256 KiB, for the next read reply, and drops a larger one after it sends the reply. The buffers of 4,096 connections hold at most about 1 GiB.
- Each connection keeps one buffer for the frames of read requests of at most 64 KiB, which the next read request reuses. The buffers of 4,096 connections hold at most 256 MiB.
- The deleted-key table held 14 MB of heap at its cap of 100,000 entries with keys of 20 bytes, measured as the heap's growth after a collection in one run.

The log's space use is separate from memory, and the segment grows with every write.
