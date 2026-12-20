# Limits

## Store

- The index holds every key in memory with its value's place, so memory grows with the number of keys and their lengths. Values stay on the disk.
- `Open` reads the whole segment, so its time grows with the segment's size.
- Each commit costs two syncs of the file (see [Log Format and Replay](format.md)), whatever the number of changes it holds (see [Operations](operations.md)).
- A compaction copies every live value, and commits wait until it ends. Reads run beside a compaction until it replaces the segment.
- A read of a value is one positioned read of the file and one checksum.
- A commit's record is built in memory before it is written.
- The store runs on systems that have `flock`, which `Open` takes from Go's `syscall` package.

## Server

Each of these limits is a constant of the server.

- The server holds at most 4,096 connections. Past that number a new connection waits unaccepted until another connection ends.
- A connection has 10 seconds from its accept to complete the first frame and read the reply, the TLS handshake included.
- The server ends a connection 5 minutes after its last complete request frame. A reply that the client leaves unread for 5 minutes also ends the connection.
- The first frame's body is at most 4,096 bytes, and a request frame's body is at most 64 MiB. The server compares a frame's length with the cap before it allocates memory for the body, and it allocates as the body's bytes arrive.
- The entries of a scan's reply stop at the first entry that brings them to 8 MiB, and so do the answers of a multi-get's reply, so such a reply exceeds 8 MiB by at most one entry. A grouped count's reply holds every group.
