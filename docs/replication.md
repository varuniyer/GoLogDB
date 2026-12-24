# Replication

## What a Replica Is

A replica is a server that holds a copy of another server's store, which is the primary. It serves reads from its copy and answers each write and administrative request with the status Replica (see [Protocol](protocol.md)). The copy may lag the primary by the commits that the replica has yet to receive, so a read on a replica can return a state that the primary left earlier.

A replica appends the primary's records to its own segments byte for byte, and it verifies every record's length and chained checksum before it writes (see [File Formats and Recovery](format.md)). It receives a commit only after the primary acknowledged it, so each state that a replica serves is a state that the primary held after a commit.

The replica logs how far it lags the primary once a minute. It reconnects after a lost connection, after 1 second at first and then after at most 30 seconds, and it stops with an error when its log diverged from the primary's or the primary's segment is older than its own.

## Command Lines

The primary admits replicas through the replication credential, whose hash `gologdb hash` prints (see [Credentials](credentials.md)):

```
gologdb -data-directory /var/lib/gologdb -admin-password-hash admin-password-hash -replication-password-hash replication-password-hash -replication-networks 192.0.2.0/24 -certificate certificate.pem -key key.pem -listen 192.0.2.1:7001
```

The replica runs on an empty directory that exists before it starts, and it reads the replication password from a file whose mode is 0600 or tighter, so the password stays out of the command line and the environment (see [Server](server.md) for the flags):

```
gologdb -data-directory /var/lib/gologdb-replica -admin-password-hash admin-password-hash -replica-of 192.0.2.1:7001 -replica-password-file replication-password -replica-certificate-authority-file certificate.pem -listen 192.0.2.2:7001
```

With `-replica-synchronous` the replica sends operation 21 in place of operation 20, and it writes the state that the primary reports to `synchronous-state`.

The replica connects over TLS and checks the primary's certificate against the host in `-replica-of`. A loopback address takes plain TCP unless `-replica-certificate-authority-file` is set. The project credentials of the replica are the primary's, which the replica loads from the stream.

## What the Stream Exposes

The stream holds the last checkpoint and the log after it, so a holder of the replication password reads every project's keys, values, and password hashes. The TLS connection keeps the stream from other readers of the network.

## Synchronous Mode

The primary answers a write after at least N replicas hold it when it runs with `-synchronous-replicas N`. A replica holds a write once its append returned, which means that the replica synced the commit's record and the marker after it. The replica reports that position in each stream request under operation 21 (see [Protocol](protocol.md)), which a replica sends under `-replica-synchronous`. Replicas that send operation 20 are copies that writes ignore.

```
gologdb -data-directory /var/lib/gologdb -admin-password-hash admin-password-hash -replication-password-hash replication-password-hash -synchronous-replicas 1 -certificate certificate.pem -key key.pem -listen 192.0.2.1:7001
gologdb -data-directory /var/lib/gologdb-replica -admin-password-hash admin-password-hash -replica-of 192.0.2.1:7001 -replica-password-file replication-password -replica-certificate-authority-file certificate.pem -replica-synchronous -listen 192.0.2.2:7001
```

The guarantee covers acknowledged writes: every write that the primary answered with OK is on at least N replicas when the answer leaves, and each replica holds it durably. A read on the primary returns the primary's committed state, which includes commits that the replicas have yet to confirm, and a failover keeps the acknowledged writes.

### Counting Replicas

The primary counts distinct replica identities, so a replica that reconnects before its old connection times out counts once. A replica is up to date after it reported the primary's sequence number on its current connection, and it stays up to date while its requests arrive within 10 seconds of each other, twice the stream wait. Each report replaces the replica's earlier number, so a replica with a replaced disk counts only the commits that it holds again. A primary that starts in this mode has no replicas up to date and answers status 10 to every write until N replicas caught up. `-synchronous-replicas` refuses a replica's command line (see [Server](server.md) for its other requirement). The number changes only by restarting the primary.

The primary logs once a minute how many replicas are up to date and the sequence number that each reported.

### Statuses

A write with status 11 (see [Protocol](protocol.md)) is on the primary and may be on a replica, so the client reads the key, or the primary's sequence number, before it sends the write again. A write that the primary refuses, such as a transaction whose conditions fail, answers at once, because it has nothing to confirm. Each administrative write follows the same rules.

An operator who prefers availability restarts the primary without `-synchronous-replicas`.

### Choosing a Replica After the Primary Fails

With F replicas, the replica with the highest sequence number among any F - N + 1 of them holds every acknowledged write. With F equal to N, any one replica holds them. With 2 replicas and N equal to 1, the operator reads both replicas' sequence numbers and promotes the higher one. The operator stops the old primary before promoting, and builds it again as a replica on an empty directory.

### Restarts and Checkpoint Copies

A replica that restarts leaves the count when its connection ends, and it counts again after it caught up, so writes get status 10 meanwhile when it is the only replica. The writes that the primary acknowledged before a restart are on the replicas already.

A replica that copies a checkpoint reports the sequence number of its old log until the copy finishes, so each write that arrives meanwhile waits for it. Writes get status 11 when the copy and the catch-up after it take longer than `-synchronous-timeout`. The copy transfers the tree and the value files and then writes and syncs them, and until the copy finishes the disk holds the old store, the copy, and the value files that the replica writes out of the copy.

## The Role File

A replica's first start writes the file `role` into its data directory, and the file holds the text `follower`. A server started without `-replica-of` refuses a directory that holds the file, and a server started with `-replica-of` refuses a directory that holds files and no role file. A primary's directory therefore stays a primary's until an operator promotes it.

`gologdb promote -data-directory DIRECTORY` removes the role file of a stopped replica, and the next start without `-replica-of` serves the directory as a primary:

```
gologdb promote -data-directory /var/lib/gologdb-replica
```

## The Replica's Identity and State

A replica that counts for the primary's writes (see [Protocol](protocol.md), operation 21) holds two more files in its data directory. `follower-identity` holds 32 hexadecimal digits and a line end, the 16 random bytes that the replica's first start made, and the primary counts replicas by that identity. `synchronous-state` holds four decimal numbers on one line: the state that the primary last reported, the number of replicas that its writes wait for, the number of replicas that it counts, and the sequence number of the replica's log at that reply. The replica replaces each file by writing a temporary file, syncing it, renaming it, and syncing the directory. Both files sit outside the log, so the log format stays as [File Formats and Recovery](format.md) states it, and the store ignores them.

## Promotion

Promotion is manual. A promoted replica holds the primary's commits through its own sequence number, and every commit above that number is lost. The command prints that warning. A promoted server gives a lost commit's sequence number to another write, so a client's condition for a version can hold for a different value than the one it read, and a condition for a value holds only for the bytes that the client names.

`gologdb promote` refuses a promotion in which an acknowledged write may be lost, and `-accept-loss` promotes anyway. It refuses when `synchronous-state` is missing, when the primary last reported the replica as behind or not counted, and when the primary's writes waited for no replica. `-primary-sequence S` and `-primary-data DIRECTORY` give the old primary's sequence number, the second by the number that `gologdb verify` prints for the directory, and the command refuses a replica below it. When the primary counted more replicas than its writes waited for, `-other-sequences A,B` gives the other replicas' sequence numbers. The command then refuses when fewer than the difference were given or when one is above the replica's own (see [Choosing a Replica After the Primary Fails](#choosing-a-replica-after-the-primary-fails)).

## Two Primaries

Two primaries can run at once. A primary that stays up after an operator promotes its replica goes on accepting commits that the promoted server never receives, and the two stores hold different histories above their shared prefix. The operator stops the old primary before promoting.

## Segments and Checkpoints

A replica appends the primary's records to segments with the primary's numbers. When the primary starts a segment, the replica starts it too and writes a checkpoint of its own from the changes before it, so the replica's checkpoints follow the primary's `-checkpoint-bytes`. The replica trims its own log by its own `-log-retain-bytes`.

The primary keeps every segment that a connected replica has still to read. A replica that was away can ask for a segment that the primary has trimmed. It then copies the primary's last checkpoint into a temporary file, writes the value files out of it, syncs them, truncates the temporary file to the tree, syncs it, renames it over its tree, removes its older segments, and reads the log from the checkpoint's segment on. Reads continue on the old state until the swap. A crash during the copy leaves the old state.
