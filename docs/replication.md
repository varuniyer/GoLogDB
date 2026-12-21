# Replication

## What a Follower Is

A follower is a server that holds a copy of another server's store, which is the primary. It serves reads from its copy and answers each write and administrative request with the status Follower (see [Protocol](protocol.md)). The copy may lag the primary by the commits that the follower has yet to receive, so a read on a follower can return a state that the primary left earlier.

A follower appends the primary's records to its own segment byte for byte, and it verifies every record's length and chained checksum before it writes (see [Log Format and Replay](format.md)). It receives a commit only after the primary acknowledged it, so each state that a follower serves is a state that the primary held after a commit.

The follower logs how far it lags the primary once a minute. It reconnects after a lost connection, after 1 second at first and then after at most 30 seconds, and it stops with an error when its log diverged from the primary's or the primary's segment is older than its own.

## Command Lines

The primary admits followers through the replication credential, whose hash `gologdb hash` prints (see [Credentials](credentials.md)):

```
gologdb -data /var/lib/gologdb -admin-password-hash admin-password-hash -replication-password-hash replication-password-hash -replication-networks 192.0.2.0/24 -certificate certificate.pem -key key.pem -listen 192.0.2.1:7001
```

The follower runs on an empty directory that exists before it starts, and it reads the replication password from a file whose mode is 0600 or tighter, so the password stays out of the command line and the environment (see [Server](server.md) for the flags):

```
gologdb -data /var/lib/gologdb-follower -admin-password-hash admin-password-hash -follow 192.0.2.1:7001 -follow-password-file replication-password -follow-ca certificate.pem -listen 192.0.2.2:7001
```

With `-follow-synchronous` the follower sends operation 21 in place of operation 20, and it reads the state that the primary reports into `synchronous-state`.

The follower connects over TLS and checks the primary's certificate against the host in `-follow`. A loopback address takes plain TCP unless `-follow-ca` is set. The project credentials of the follower are the primary's, which the follower loads from the stream.

## What the Stream Exposes

The stream holds the whole log, so a holder of the replication password reads every project's keys, values, and password hashes. The TLS connection keeps the stream from other readers of the network.

## The Role File

A follower's first start writes the file `role` into its data directory. A server started without `-follow` refuses a directory that holds the file, and a server started with `-follow` refuses a directory that holds files and no role file. A primary's directory therefore stays a primary's until an operator promotes it.

`gologdb promote -data DIRECTORY` removes the role file of a stopped follower, and the next start without `-follow` serves the directory as a primary:

```
gologdb promote -data /var/lib/gologdb-follower
```

## The Follower's Identity and State

A follower that counts for the primary's writes (see [Protocol](protocol.md), operation 21) holds two more files in its data directory. `follower-identity` holds 32 hexadecimal digits and a line end, the 16 random bytes that the follower's first start made, and the primary counts followers by that identity. `synchronous-state` holds four decimal numbers on one line: the state that the primary last reported, the number of followers that its writes wait for, the number of followers that it counts, and the sequence number of the follower's log at that reply. The follower replaces each file by writing a temporary file, syncing it, renaming it, and syncing the directory. Both files sit outside the log, so the log format stays as [Log Format and Replay](format.md) states it, and the store ignores them.

## Promotion

Promotion is manual. A promoted follower holds the primary's commits through its own sequence number, and every commit above that number is lost. The command prints that warning. A promoted server gives a lost commit's sequence number to another write, so a client's condition for a version can hold for a different value than the one it read, and a condition for a value holds only for the bytes that the client names.

## Two Primaries

Two primaries can run at once. A primary that stays up after an operator promotes its follower goes on accepting commits that the promoted server never receives, and the two stores hold different histories above their shared prefix. The operator stops the old primary before promoting.

## The Primary's Compaction

A compaction of the primary writes a new segment. The follower then streams that segment from its first byte into a temporary file, syncs it, renames it over the old segment's name, and swaps its index for the one that it built beside the old index. Reads continue on the old segment until the swap. The follower takes a new segment only after it holds a marker at the end of what it received, and its segment changes only through the primary's compactions.
