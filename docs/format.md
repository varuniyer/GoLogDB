# Log Format and Replay

The log is the sequence of the store's records. The store keeps the log in one file in its directory, a segment, whose name is the segment's number as eight decimal digits and `.log`. The first segment is `00000000.log`. A compaction writes the next segment and removes the one before it (see [Compaction](#compaction)). A segment's keys have a copy in the file named for it with `.index-log`, an index file (see [Index File](#index-file)).

## Records

A segment is a sequence of records. Every integer is big-endian. A record is a header of 12 bytes and a payload:

| Bytes | Field |
| --- | --- |
| 4 | the payload's length |
| 4 | the bitwise complement of that length |
| 4 | the CRC-32C of the payload, continued from the checksum of the record before it |
| length | the payload |

The checksum of a segment's first record continues from the segment's number. A record therefore verifies only at its own place in its own segment, so a copied, moved, or removed record fails the check of the record that follows it.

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
| 4 | the CRC-32C of the key, the version, and the value |

A compressed put is the byte 2 and the fields of a put, with the stored bytes of the value in the place of the value. The stored bytes are the number of the dictionary that compressed the value in 4 bytes, which is 0 for none, and a deflate stream (RFC 1951) of the value. The store writes a compressed put for a value that deflate shortens, and a put for any other value.

A delete is the byte 1, the key's length in 4 bytes, and the key.

The checksum after a value lets a read verify one value with one positioned read of the file, without the rest of its record. The checksum covers the key, the version, and the value as stored, so a read returns a value only for the key and the version that the index holds for it, and a verification needs no inflation. A value that inflates past 64 MiB is a damaged record.

## Dictionaries

A dictionary is bytes that deflate treats as text that came before a value, so a value that resembles the dictionary compresses to fewer bytes. The store holds the dictionary with the number n as a put of 1 to 32 KiB under the key of a zero byte and n in 4 bytes. A dictionary is raw, and its number is above 0 and above every number stored before it, so the highest number names the newest dictionary. Nothing changes a dictionary after its put.

A commit compresses its values with the highest-numbered dictionary that the commits before it stored, and with none while the store holds none. A commit that stores a dictionary compresses its own values with the earlier one. A read finds the dictionary that a compressed put names by that put's number, through the index, and reads it once. A value keeps the dictionary that compressed it until a later put replaces the value.

`Open` returns the damage error for a log that holds a compressed put that names a dictionary absent from the log. A read of a value whose dictionary is damaged returns the damaged-value error. The store keeps the keys that start with a zero byte for its own records.

## How a Read Works

The index is a skip list ordered by key. It holds one node per key, and a node holds the key, the key's version, and the place of the key's latest value in the segment (see [Limits](limits.md) for its memory). `Open` builds the index from the segment (see [Replay](#replay)).

A get walks the index to the key's node and then makes the positioned read of the previous section. `AppendValue` makes that read straight into the reply buffer that the server passes it. A key that the store lacks or has deleted leaves the index without a node, so the index answers a get for it.

A scan and a count walk the index in key order from the start of the range. A scan reads the segment for the values of the entries it returns, and [Operations](operations.md#reads) lists the reads that the index answers.

## Commits

A commit appends its record and syncs the file, then appends a marker and syncs the file again. The store acknowledges the commit after the second sync. The marker is what separates two cases at the next open. A bad record that a marker precedes and only zero bytes or the file's end follow is a commit that a power cut interrupted, and the store truncates it. A write that a power cut tore leaves zero bytes after its written ones. A bad record with other bytes after it is damage, because a synced marker follows every acknowledged record.

A prefix of a segment that ends at a marker is a log of its own, which is what a backup holds (see [Backup](backup.md)).

A write or a sync that fails leaves the file's end unknown, so the store returns the error for that commit and for every later commit and compaction until the process opens the store again. A sync that fails is the store's last sync of that file.

## Replay

`Open` first removes every file whose name ends in `.tmp`, which is a segment or an index file that a compaction left unfinished. It returns an error for a `.log` file whose name is other than eight decimal digits. With several segments it syncs the directory, keeps the segment with the highest number, and removes the others, because a compaction's segment holds every live record. It also removes each index file whose segment number differs from the kept segment's.

`Open` then looks for the kept segment's index file. An index file that it accepts (see [Index File](#index-file)) gives it the index, the sequence number, and the chained checksum at the index file's covered position, and `Open` reads the segment from that position on. Otherwise `Open` reads the segment from its start. Either way it puts each record's changes into the index and stops at the first of these:

- The file ends inside a header or inside the payload that a header states. That is a commit that a power cut interrupted.
- A header's two length fields disagree. When only zero bytes follow that header, a length reached the disk without its bytes, which is also an interrupted commit. Any other byte after it is damage.
- A payload fails its checksum or holds a change that the format excludes. Commits says which of these are interrupted commits and which are damage.
- A read fails. `Open` returns the error.

`Open` also builds the deleted-key table from the records' deletes (see [Conditions on a Range](operations.md#conditions-on-a-range)). `Open` reads only from the covered position on, so damage before it shows when a read returns a damaged value and when `gologdb verify` reads the whole segment.

`Open` returns an error for damage after the covered position and names the segment and the offset. For an interrupted commit it truncates the file to the end of the last whole record, syncs the file, appends a marker when the last record lacks one, syncs the file again, and syncs the directory. A whole record without its marker is a commit that a power cut interrupted between its two syncs. `Open` keeps it.

## Index File

An index file holds the keys of its segment in key order, each with the place of its value, the version, and whether the value is compressed, so `Open` builds the index without reading the values. Its file is named for the segment with `.index-log`, as `00000000.index-log`. The index file is derived data. When the file is missing, partially written, damaged, of another format version or segment, or at odds with the segment, `Open` ignores it, replays the whole segment, and the open succeeds.

The index file's records have the header of a segment's records (see [Records](#records)), and the checksum of the first continues from the segment's number. The first record is the header record, and chunk records follow it until the file ends. The header record's payload is the byte 3 and these fields:

| Bytes | Field |
| --- | --- |
| 4 | the magic `GLIX` |
| 4 | the format version, which is 1 |
| 4 | the segment's number |
| 8 | the covered position, which is the offset where a marker of the segment ends |
| 4 | the segment's chained checksum at the covered position |
| 8 | the sequence number of the last commit before the covered position |
| 8 | the sequence number of the segment's first record, which is 0 for the first segment |
| 8 | the minimum accepted sequence |
| 8 | the number of keys |
| 8 | the number of deletions that follow |
| | each deletion: the key's length in 4 bytes, the key, and the sequence number of its delete in 8 bytes |

The deletions are the deleted-key table's entries after the segment's first sequence number, in the table's order, which is what a replay of the segment builds. A chunk record's payload is the byte 1 and the keys' entries in increasing key order, of about 1 MiB each. An entry holds these varints, whose unsigned form is that of `encoding/binary`, and the suffix's bytes:

| Field | Encoding |
| --- | --- |
| the number of bytes that the key shares with the key before it | unsigned varint |
| the length of the rest of the key | unsigned varint |
| the rest of the key | bytes |
| the value's offset minus the offset of the entry before it | signed varint |
| the stored length of the value, doubled, plus 1 for a compressed value | unsigned varint |
| the version | unsigned varint |

`Open` accepts an index file when all of these hold. Every record verifies, and nothing follows the last one. The keys increase, and their count equals the header's. Every value lies between the first record and the covered position. The segment holds at least the covered position and has a marker there. The test of the marker is one read of the 12 bytes that end at the covered position, whose header must be a marker's and whose checksum must equal the index file's chained checksum. The chained checksum makes an index file fit only the history that it covers, so an index file of another log, a log that a restore or a truncation changed before the covered position, and a log that ends earlier all fail it.

The store writes an index file to the file's name with `.tmp` added, syncs it, and renames it, so a reader sees the old file or the new one. A commit leaves the index file alone. The store writes an index file at these times:

- `Close` writes one when the segment has grown past the position that the last index file covers.
- A compaction writes the new segment's index file (see [Compaction](#compaction)). A cut between the two renames leaves a segment without an index file, which `Open` replays.
- A replica's `Finish` of a segment copy writes the new segment's index file the same way. A replica appends the primary's bytes and writes its own index files, and the primary sends only its log bytes.
- `CompactIfDue` and a replica's `WriteIndexIfDue` write one once the segment has grown past the covered position by the after bytes and by the rewrite ratio times the index file's size. `SetIndexFile` sets both, to 64 MiB and 1.0 by default. After a crash, `Open` replays the segment from the covered position, which is up to that growth.

An index file after a compaction has no deletions (see [Conditions on a Range](operations.md#conditions-on-a-range)).

## Compaction

A compaction writes every live key with its value and its version to a file named for the next segment with `.tmp` added. Its records carry the store's last sequence number, and it writes at least one record, so an empty store keeps its sequence number. It ends the file with a marker, syncs the file, writes the new segment's index file, renames the file to the segment's name, renames the index file, syncs the directory, removes the old segment and its index file, and syncs the directory again. A compaction goes on when its index file fails to write, and a later write of the index file supplies it.

A compaction that fails before the rename removes its file and leaves the store as it was. From the rename on, the next open would take the new segment, so a failure there makes the store return that error for every later commit.

A compaction reads each value through its checksum, so it returns an error for a damaged value and writes no segment.
