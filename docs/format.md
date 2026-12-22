# Log Format and Replay

The log is the sequence of the store's records. The store keeps the log in one file in its directory, a segment, whose name is the segment's number as eight decimal digits and `.log`. The first segment is `00000000.log`. A compaction writes the next segment and removes the one before it (see [Compaction](#compaction)).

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

`Open` first removes every file whose name ends in `.tmp`, which is a segment that a compaction left unfinished. It returns an error for a `.log` file whose name is other than eight decimal digits. With several segments it syncs the directory, keeps the segment with the highest number, and removes the others, because a compaction's segment holds every live record.

`Open` then reads the segment from its start and puts each record's changes into the index. It stops at the first of these:

- The file ends inside a header or inside the payload that a header states. That is a commit that a power cut interrupted.
- A header's two length fields disagree. When only zero bytes follow that header, a length reached the disk without its bytes, which is also an interrupted commit. Any other byte after it is damage.
- A payload fails its checksum or holds a change that the format excludes. Commits says which of these are interrupted commits and which are damage.
- A read fails. `Open` returns the error.

`Open` also builds the deleted-key table from the records' deletes (see [Conditions on a Range](operations.md#conditions-on-a-range)).

`Open` returns an error for damage and names the segment and the offset. For an interrupted commit it truncates the file to the end of the last whole record, syncs the file, appends a marker when the last record lacks one, syncs the file again, and syncs the directory. A whole record without its marker is a commit that a power cut interrupted between its two syncs. `Open` keeps it.

## Compaction

A compaction writes every live key with its value and its version to a file named for the next segment with `.tmp` added. Its records carry the store's last sequence number, and it writes at least one record, so an empty store keeps its sequence number. It ends the file with a marker, syncs the file, renames it to the segment's name, syncs the directory, removes the old segment, and syncs the directory again.

A compaction that fails before the rename removes its file and leaves the store as it was. From the rename on, the next open would take the new segment, so a failure there makes the store return that error for every later commit.

A compaction reads each value through its checksum, so it returns an error for a damaged value and writes no segment.
