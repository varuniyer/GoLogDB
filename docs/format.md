# File Formats and Recovery

The store's directory holds the tree, the value files, and the log. The tree, `data.btree`, holds the keys and the small values as of the last checkpoint, and the value files hold its large values. The log holds the commits since then, and the store replays it when it opens. A checkpoint writes the log's changes into the tree (see [Checkpoints](#checkpoints)).

## Records

The log is a sequence of records in numbered files, its segments. A segment's name is its number as eight decimal digits and `.log`, and the first is `00000000.log`. Every integer is big-endian. A record is a header of 12 bytes and a payload:

| Bytes | Field |
| --- | --- |
| 4 | the payload's length |
| 4 | the bitwise complement of that length |
| 4 | the CRC-32C of the payload, continued from the checksum of the record before it |
| length | the payload |

The checksum runs on across segments, so a segment's first record continues from the last record of the segment before it. A record therefore verifies only at its own place in its own history, and a copied, moved, or removed record fails the check of the record that follows it.

A record with an empty payload is a marker. Every other payload is one commit:

| Bytes | Field |
| --- | --- |
| 8 | the commit's last sequence number |
| | the commit's changes, one after another |

A put is the byte 0 and these fields:

| Bytes | Field |
| --- | --- |
| 4 | the key's length |
| | the key |
| 8 | the version, which is the commit's sequence number at the put |
| 4 | the value's length |
| | the value |

A compressed put is the byte 2 and the fields of a put, with the stored bytes of the value in the place of the value. The stored bytes are the number of the dictionary that compressed the value in 4 bytes, which is 0 for none, and a deflate stream (RFC 1951) of the value. The store writes a compressed put for a value that deflate shortens, and a put for any other value. A value that inflates past 64 MiB is damaged.

A delete is the byte 1, the key's length in 4 bytes, and the key.

## The Tree

`data.btree` is a sequence of pages of 16 KiB. A page is a header of 13 bytes and its data:

| Bytes | Field |
| --- | --- |
| 4 | the CRC-32C of the page's number in 4 bytes, followed by the rest of the header and the data |
| 4 | the number of the page that continues this one |
| 1 | 1 when a page continues this one, and 0 otherwise |
| 4 | the data's length |
| length | the data |

A chain of pages holds a node that exceeds one page, and another chain holds the meta data (see [Nodes](#nodes)). A read verifies the checksum of every page that it reads.

### Roots

Pages 0 and 1 are the two root slots. A root's data is the magic `GLB3`, the generation in 8 bytes, then the root node's page in 4 bytes and 1 byte that is 1 when the tree holds a key, the number of pages that the tree covers in 4 bytes, the first page of the meta data in 4 bytes and 1 byte that is 1 when the root has meta data, then the number of the segment that follows the checkpoint and the chained checksum at that segment's start in 4 bytes each, and the sequence number there in 8 bytes. A root goes into the slot of its generation modulo 2, and the store opens with the verifying root of the higher generation. A failed read of a slot fails the open.

### Nodes

A node's data starts with 1 for a leaf or 0 for an inner node. Its entries follow in key order. An entry holds the number of bytes that its key shares with the key before it, the length of the rest of the key, and that rest. The numbers are unsigned varints of `encoding/binary`. An entry of an inner node ends with the page of its child, whose keys run from the entry's key to the next entry's, and the number of keys under that child. The first child also holds every lower key. An entry of a leaf ends with 1 for a compressed value or 0 in one byte, the version, the stored length of the value, and the value. A value longer than 512 bytes lies in a value file, and in place of the value the entry holds the file's number in 8 bytes and the offset of the value's record as an unsigned varint.

The meta data is the free pages, as their number and then each page in 4 bytes, then the value files, as their number and then for each its number in 8 bytes, its size, and its dead bytes, followed by the deleted-key table (see [Conditions on a Range](operations.md#conditions-on-a-range)). The table is its minimum accepted sequence, and then each deletion's key length, key, and sequence number. Every other number of the meta data is an unsigned varint.

## Value Files

A checkpoint that writes a large value writes all of them to one new file, whose name is a random 64-bit number in 16 hexadecimal digits and `.val`, so every file of every store has its own name. A file is immutable from the moment a root names it. It holds one record for each value:

| Bytes | Field |
| --- | --- |
| 4 | the CRC-32C of the file's number and the record's offset in 8 bytes each, followed by the rest of the record |
| | the key's length and the value's length, as unsigned varints |
| | the key |
| | the value's stored bytes |

The meta data counts the bytes of each file's records that the tree has dropped, its dead bytes, and a checkpoint that leaves a file with only dead bytes drops it from the list. A file with more dead bytes than half its size is collected by the next checkpoint that writes: the checkpoint reads the file, and each record that the tree still names moves to the new file. One checkpoint moves about `-checkpoint-bytes` of values at most. Collection stops at a damaged record, and the file keeps that record and those after it. A checkpoint removes a dropped file after the reads of earlier trees, and the backups, verifications, and copies of a checkpoint that read the tree, have ended.

## Dictionaries

A dictionary is bytes that deflate treats as text that came before a value, so a value that resembles the dictionary compresses to fewer bytes. The store holds the dictionary with the number n as a put of 1 to 32 KiB under the key of a zero byte and n in 4 bytes. A dictionary is raw, and its number is above 0 and above every number stored before it, so the highest number names the newest dictionary. Nothing changes a dictionary after its put.

A commit compresses its values with the highest-numbered dictionary that the commits before it stored, and with none while the store holds none. A commit that stores a dictionary compresses its own values with the earlier one. A read finds the dictionary that a compressed put names by that put's number and reads it once. A value keeps the dictionary that compressed it until a later put replaces the value.

`Open` returns the damage error when a replayed compressed put names a dictionary that the store lacks. A read of a value whose dictionary is damaged returns the damaged-value error. The store keeps the keys that start with a zero byte for its own records.

## How a Read Works

The changes since the last checkpoint are in an ordered map in memory, where a delete leaves a tombstone. While a checkpoint runs, the changes that it is writing are the frozen changes, in a second such map. A read looks in the newer changes, then the frozen changes, then the tree on disk. A scan merges the three in key order. A count reads the numbers of keys that the inner nodes state, descending only where the range or a group ends, and then adds what each change in memory adds or removes. The first count that meets a changed key looks up whether what lies under its change holds the key, and keeps the answer. A read runs beside commits and checkpoints without blocking them: the maps in memory are persistent, so a commit copies the paths that it changes, and the read keeps the pages of its tree from reuse until it ends. The store keeps decoded nodes of the tree in a cache of bounded size, and it reads a large value from its value file at each use.

## Commits

A commit appends its record and syncs the segment, then appends a marker and syncs the segment again. The store acknowledges the commit after the second sync. The marker is what separates two cases at the next open. A bad record that a marker precedes and only zero bytes or the file's end follow is a commit that a power cut interrupted, and the store truncates it. A write that a power cut tore leaves zero bytes after its written ones. A bad record with other bytes after it is damage, because a synced marker follows every acknowledged record.

A write or a sync of the log that fails, a sync of a checkpoint that fails, and a failed write of its root leave a file's end unknown, so the store returns the error for that commit or checkpoint and for every later one until the process opens the store again. A checkpoint whose write of a node or a value fails keeps its changes in memory, and a later checkpoint writes them. A sync that fails is the store's last sync of that file.

## Checkpoints

A checkpoint is due once the changes in memory, or the current segment, reach `-checkpoint-bytes`. It starts the next segment, syncs the directory, and freezes the changes in memory, while commits go on into the new segment. It then writes the large values to a new value file and the changed nodes to pages that the last checkpoint leaves unused, so that checkpoint stays whole until the new one is durable. It syncs the value file and the directory, then the tree, writes the new root into the other slot, and syncs the tree again. The pages that the new tree no longer uses join the free list, and later checkpoints write over them. The tree's file only grows. Once the reads and copies of earlier trees end, later checkpoints write over the free pages, so the file stays near the size of its largest tree plus the pages that one checkpoint replaces. A node under a quarter of a page joins a sibling.

A commit waits for the checkpoint once the changes in memory reach twice the bound, so a failing checkpoint stops commits before memory grows further.

A checkpoint then trims the log. It keeps the segments from the checkpoint's own on, the earlier segments that fit in `-log-retain-bytes`, and every segment that a connected replica has still to read. A checkpoint writes over a page that a tree left only once every read of an earlier tree has ended. While a backup, a verification, or a replica's copy of a checkpoint reads the tree, a checkpoint appends to the file instead of writing over free pages, and it leaves the log untrimmed.

## Recovery

`Open` removes every file whose name ends in `.tmp`. It also removes every value file that the root leaves unnamed, and it keeps these value files while a backup reads the tree. It returns an error for a `.log` file whose name is other than eight decimal digits. It reads the two root slots, and it writes and syncs the one that it chose, because the root may be in the page cache alone. A directory without a root may hold only empty segments, which a crash during the first open leaves. A segment with bytes beside no root is damage.

When the root's segment and every later one are absent, `Open` removes the earlier segments, which a replica's copy of a checkpoint leaves behind, syncs the directory, and starts the root's segment. `Open` then replays the segments from the root's one on, which must be consecutive, and it stops at the first of these:

- The last segment ends inside a header or inside the payload that a header states. That is a commit that a power cut interrupted.
- A header's two length fields disagree. When only zero bytes follow that header, a length reached the disk without its bytes, which is also an interrupted commit. Any other byte after it is damage.
- A payload fails its checksum or holds a change that the format excludes. [Commits](#commits) says which of these are interrupted commits and which are damage.
- A segment before the last one ends anywhere but at a marker, which is damage.
- A read fails. `Open` returns the error.

A replay that passes `-checkpoint-bytes` of changes writes a checkpoint between two segments, so the changes stay bounded. For an interrupted commit `Open` truncates the segment to the end of the last whole record, syncs it, appends a marker when the last record lacks one, syncs it again, and syncs the directory. A whole record without its marker is a commit that a power cut interrupted between its two syncs. `Open` keeps it.

`Open` reads the roots, the meta data, and the nodes that its dictionary checks and checkpoints need, so damage elsewhere in the tree shows when a read reaches it and when `gologdb verify` reads the whole tree.
