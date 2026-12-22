# Replication

## What a Follower Is

A follower is a server that holds a copy of another server's store, which is the primary. It serves reads from its copy and answers each write and administrative request with the status Follower (see [Protocol](protocol.md)). The copy may lag the primary by the commits that the follower has yet to receive, so a read on a follower can return a state that the primary left earlier.

A follower appends the primary's records to its own segment byte for byte, and it verifies every record's length and chained checksum before it writes (see [Log Format and Replay](format.md)). It receives a commit only after the primary acknowledged it, so each state that a follower serves is a state that the primary held after a commit.

The follower logs how far it lags the primary once a minute. It reconnects after a lost connection, after 1 second at first and then after at most 30 seconds, and it stops with an error when its log diverged from the primary's or the primary's segment is older than its own.

## Command Lines

The primary admits followers through the replication credential, whose hash `gologdb hash` prints (see [Credentials](credentials.md)):

```
gologdb -data-directory /var/lib/gologdb -admin-password-hash admin-password-hash -replication-password-hash replication-password-hash -replication-networks 192.0.2.0/24 -certificate certificate.pem -key key.pem -listen 192.0.2.1:7001
```

The follower runs on an empty directory that exists before it starts, and it reads the replication password from a file whose mode is 0600 or tighter, so the password stays out of the command line and the environment (see [Server](server.md) for the flags):

```
gologdb -data-directory /var/lib/gologdb-follower -admin-password-hash admin-password-hash -follow 192.0.2.1:7001 -follow-password-file replication-password -follow-certificate-authority-file certificate.pem -listen 192.0.2.2:7001
```

With `-follow-synchronous` the follower sends operation 21 in place of operation 20, and it writes the state that the primary reports to `synchronous-state`.

The follower connects over TLS and checks the primary's certificate against the host in `-follow`. A loopback address takes plain TCP unless `-follow-certificate-authority-file` is set. The project credentials of the follower are the primary's, which the follower loads from the stream.

## What the Stream Exposes

The stream holds the whole log, so a holder of the replication password reads every project's keys, values, and password hashes. The TLS connection keeps the stream from other readers of the network.

## Synchronous Mode

The primary answers a write after at least N followers hold it when it runs with `-synchronous-followers N`. A follower holds a write once its append returned, which means that the follower synced the commit's record and the marker after it. The follower reports that position in each stream request under operation 21 (see [Protocol](protocol.md)), which a follower sends under `-follow-synchronous`. Followers that send operation 20 are copies that writes ignore.

```
gologdb -data-directory /var/lib/gologdb -admin-password-hash admin-password-hash -replication-password-hash replication-password-hash -synchronous-followers 1 -certificate certificate.pem -key key.pem -listen 192.0.2.1:7001
gologdb -data-directory /var/lib/gologdb-follower -admin-password-hash admin-password-hash -follow 192.0.2.1:7001 -follow-password-file replication-password -follow-certificate-authority-file certificate.pem -follow-synchronous -listen 192.0.2.2:7001
```

The guarantee covers acknowledged writes: every write that the primary answered with OK is on at least N followers when the answer leaves, and each follower holds it durably. A read on the primary returns the primary's committed state, which includes commits that the followers have yet to confirm, and a failover keeps the acknowledged writes.

### Counting Followers

The primary counts distinct follower identities, so a follower that reconnects before its old connection times out counts once. A follower is up to date after it reported the primary's sequence number on its current connection, and it stays up to date while its requests arrive within 10 seconds of each other, twice the stream wait. Each report replaces the follower's earlier number, so a follower with a replaced disk counts only the commits that it holds again. A primary that starts in this mode has no followers up to date and answers status 10 to every write until N followers caught up. `-synchronous-followers` refuses a follower's command line (see [Server](server.md) for its other requirement). The number changes only by restarting the primary.

The primary logs once a minute how many followers are up to date and the sequence number that each reported.

### Statuses

A write with status 11 (see [Protocol](protocol.md)) is on the primary and may be on a follower, so the client reads the key, or the primary's sequence number, before it sends the write again. A write that the primary refuses, such as a transaction whose conditions fail, answers at once, because it has nothing to confirm. Each administrative write follows the same rules.

An operator who prefers availability restarts the primary without `-synchronous-followers`.

### Choosing a Follower After the Primary Fails

With F followers, the follower with the highest sequence number among any F - N + 1 of them holds every acknowledged write. With F equal to N, any one follower holds them. With 2 followers and N equal to 1, the operator reads both followers' sequence numbers and promotes the higher one. The operator stops the old primary before promoting, and builds it again as a follower on an empty directory.

### Restarts and Compactions

A follower that restarts leaves the count when its connection ends, and it counts again after it caught up, so writes get status 10 meanwhile when it is the only follower. The writes that the primary acknowledged before a restart are on the followers already.

A compaction of the primary writes a new segment, which a follower receives into a temporary file. The follower's stored log stays the old segment until the segment copy finishes, so its reported sequence number stays where it was and each write that arrives meanwhile waits. Writes get status 11 when the segment copy takes longer than `-synchronous-timeout`. The segment copy transfers the live data once, so it takes about the live bytes over the link's rate plus the sync of the temporary file. An operator sets `-synchronous-timeout` above that time for the store's size.

## The Role File

A follower's first start writes the file `role` into its data directory. A server started without `-follow` refuses a directory that holds the file, and a server started with `-follow` refuses a directory that holds files and no role file. A primary's directory therefore stays a primary's until an operator promotes it.

`gologdb promote -data-directory DIRECTORY` removes the role file of a stopped follower, and the next start without `-follow` serves the directory as a primary:

```
gologdb promote -data-directory /var/lib/gologdb-follower
```

## The Follower's Identity and State

A follower that counts for the primary's writes (see [Protocol](protocol.md), operation 21) holds two more files in its data directory. `follower-identity` holds 32 hexadecimal digits and a line end, the 16 random bytes that the follower's first start made, and the primary counts followers by that identity. `synchronous-state` holds four decimal numbers on one line: the state that the primary last reported, the number of followers that its writes wait for, the number of followers that it counts, and the sequence number of the follower's log at that reply. The follower replaces each file by writing a temporary file, syncing it, renaming it, and syncing the directory. Both files sit outside the log, so the log format stays as [Log Format and Replay](format.md) states it, and the store ignores them.

## Promotion

Promotion is manual. A promoted follower holds the primary's commits through its own sequence number, and every commit above that number is lost. The command prints that warning. A promoted server gives a lost commit's sequence number to another write, so a client's condition for a version can hold for a different value than the one it read, and a condition for a value holds only for the bytes that the client names.

`gologdb promote` refuses a promotion in which an acknowledged write may be lost, and `-accept-loss` promotes anyway. It refuses when `synchronous-state` is missing, when the primary last reported the follower as behind or not counted, and when the primary's writes waited for no follower. `-primary-sequence S` and `-primary-data DIRECTORY` give the old primary's sequence number, the second by the number that `gologdb verify` prints for the directory, and the command refuses a follower below it. When the primary counted more followers than its writes waited for, `-other-sequences A,B` gives the other followers' sequence numbers. The command then refuses when fewer than the difference were given or when one is above the follower's own (see [Choosing a Follower After the Primary Fails](#choosing-a-follower-after-the-primary-fails)).

## Two Primaries

Two primaries can run at once. A primary that stays up after an operator promotes its follower goes on accepting commits that the promoted server never receives, and the two stores hold different histories above their shared prefix. The operator stops the old primary before promoting.

## The Primary's Compaction

A compaction of the primary writes a new segment. The follower then streams that segment from its first byte into a temporary file, syncs it, renames it over the old segment's name, and swaps its index for the one that it built beside the old index. Reads continue on the old segment until the swap. The follower takes a new segment only after it holds a marker at the end of what it received, and its segment changes only through the primary's compactions.
