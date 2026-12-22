# Operations

The package `store` is the store's interface. `store.Open` opens a directory, and `Close` releases it and writes an index snapshot (see [Index Snapshot](format.md#index-snapshot)). `store.OpenWithoutIndexSnapshot` opens a directory as `Open` does, except that it replays the whole segment and ignores every index snapshot. `Open` holds an exclusive advisory lock on the directory until `Close`, taken with `flock`, so a second store on the same directory fails to open, in the same process or another.

Keys and values are arbitrary bytes. A key or a value is at most 4 GiB less one byte, and so is the record of one commit.

## Versions

Every commit that changes the store takes the next sequence number, starting at 1, and `Advance` gives a commit the number after its last one too. A key's version is the sequence number that its commit held when it last put the key, so a commit that advances between two puts of one key gives each put its own version. The log stores each version beside its value, and a compaction copies the versions and the store's last sequence number, so versions survive restarts and compactions, and a key that is deleted and put again takes a higher version than before.

## Reads

`View` runs a function on a `Reader`, which reads the state after the last commit. That state stays fixed while the function runs.

- `Get` returns a key's value and version.
- `AppendValue` reads a key's value onto the end of a caller's slice and returns the extended slice with the version, so a caller that builds a reply reads the value into it without a second copy.
- `AppendValueIfVersionDiffers` appends the value only when the key's version differs from the one the caller passes, and a caller that holds no value passes 0.
- `MultiGet` returns the entries of the keys that the store holds and lists the keys that it lacks.
- `Exists` reports whether the store holds a key.
- `CommittedSequence` returns the sequence number of the store's last commit, which is 0 before the first.
- `Scan` returns the entries of a range. The range holds the keys that start with `Prefix` and lie from `Start` to `End`, and only a set `HasEnd` applies `End`. `Scan` returns them in key order or in reverse, up to a limit, and reports whether more follow. With `Resume`, it returns the keys that follow `After` in that order, so the last key of one scan continues the range in the next. With `keysOnly` it leaves the values out.
- `Count` returns the number of keys that start with a prefix.
- `CountByDelimiter` and `CountByLength` count the keys that start with a prefix in groups. A key's group is the key through the first delimiter after the prefix, or the key's first bytes up to a length.

`Exists`, `Count`, the grouped counts, and a keys-only `Scan` read the index alone.

## Writes

`Update` runs a function on a `Transaction` and commits its changes as one record. The changes of one `Update` become visible together, and `Update` returns nil once they are durable. An error from the function commits nothing. One commit runs at a time.

- `Put` and `Delete` change a key.
- `Get` reads a key as the commit so far leaves it. The server's put and delete that return the previous value call `Get` before they change the key.
- `Add` adds an amount to a counter and returns the sum. A counter is a value that holds a 64-bit integer in decimal, and a missing key counts as 0. `Add` returns an error for a value that holds other text and for a sum that overflows.
- `DeleteRange` deletes the first keys of a range in key order, up to a limit, and returns the number deleted, the last key it deleted, and whether the range holds more. It sees the commit's earlier changes: it deletes the keys that they put and counts none that they deleted. A caller that continues a range starts at the last deleted key and a zero byte. A held lease is a key like another, so `DeleteRange` removes it.
- `Batch` takes conditions and a function. Each condition names a key and either a version, absence, or a value, or names a range of keys and a sequence number (see [Conditions on a Range](#conditions-on-a-range)). When every condition holds in the commit so far, `Batch` runs the function, and an error from the function removes the function's changes and keeps the commit's earlier ones. A version or absence condition reads the index and no value, so its cost does not follow the size of the value. A value condition holds when the commit so far holds the key with exactly that value, and an absent key holds no value, so a condition with an empty value fails on an absent key. For a raw value the store compares the lengths from the index first and reads the value from the log only when they are equal, so the read is at most the length the condition names. For a compressed value the store reads and inflates the value, because the index holds the stored length. Several batches in one `Update` share one commit and its two syncs.
- `SetCompressionDictionary` stores a compression dictionary and returns `ErrDictionary` for a number or a size that breaks the rules of [Dictionaries](format.md#dictionaries).
- `Lease` gives a key's lease to an owner for a duration from a time that the caller passes. It succeeds when the key is absent, when the lease expired by that time, or when that owner holds the lease, which renews it. Otherwise it returns the holder's expiry. The value under the key is the expiry in nanoseconds since the Unix epoch in 8 bytes, and then the owner.

## Conditions on a Range

A range condition holds when the keys in `[Key, End)` are as they were at the sequence number `Since`, which means that the last put, delete, or insert in the range came at or before `Since`. A condition without `HasEnd` is unbounded above. The store decides it from three sources: the index, where a put or an insert leaves a node whose version is above `Since`, the deleted-key table, and the changes of the commit so far. A deleted key leaves no node in the index, so the table holds each deleted key with the sequence number of its last delete, for the newest deletes up to a cap (see [Limits](limits.md)). A delete in a commit takes the commit's last sequence number, which makes the table the same after an open as before it. A commit that deletes one key twice counts one delete toward the cap.

The minimum accepted sequence is the lowest `Since` for which the table's answer is complete. It is 0 until a store drops a delete. A dropped delete raises it to that delete's sequence number, and opening a compacted segment sets it to the segment's first record's sequence number. A compaction keeps the table and leaves the minimum as it is, in the store that runs it. A snapshot gives the table that a replay builds (see [Index Snapshot](format.md#index-snapshot)). A follower fills its table from the records that it appends, and a replacement segment starts a new table with the minimum of an open of that segment. A condition whose `Since` is below the minimum fails, even when nothing in its range changed. A `Since` after the store's last commit returns `ErrFutureSequence`. The keys that one `Batch`'s range conditions scan stop at a limit (see [Limits](limits.md)), where `Batch` returns `ErrScanLimit`.

## Compaction

`Compact` writes the live records to a new segment, and an index snapshot of it. `CompactIfDue` does so once the segment is larger than four times its live records plus 64 MiB. Otherwise it writes an index snapshot once one is due (see [Index Snapshot](format.md#index-snapshot)). `CompactIfDue` returns the error of that work. A caller runs `CompactIfDue` after its commits, which stay committed whatever it returns.

## Replication

`ReadLog` returns whole records of the current segment after a position, `AppendLog` appends a chunk of them to a follower, and `BeginReplacement` takes a primary's new segment (see [Replication](replication.md)).

## Backup

`Backup` writes the backup of a store and `Verify` checks one (see [Backup](backup.md)). `VerifyIndex` also loads the segment's index snapshot and requires its state to equal a replay's, and `RebuildIndex` replays a stopped store's segment and writes a new snapshot.
