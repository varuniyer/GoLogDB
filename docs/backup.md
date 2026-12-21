# Backup

## What a Backup Is

A backup is the first bytes of the newest segment, through the last marker in it. The store appends to a segment and leaves every byte below its end as written, and a compaction writes a new segment and removes the old one with its bytes as they were. A reader therefore reads a consistent state while a server has the store open. It opens the segment read-only and leaves the directory lock to the server (see [Log Format and Replay](format.md)).

A backup keeps the segment's name, because the checksum of its first record continues from the segment's number. A backup ends at a marker, so it is a valid log whose sequence number is the one of the last commit before that marker.

A backup holds every commit that the store acknowledged before the read began (see [Commits](format.md#commits)) and can hold one more, a commit whose marker the page cache holds and that the store is still waiting to acknowledge. A power cut at that moment could leave the same state (see [Durability](durability.md)).

## Go Functions

`store.Backup(data, to)` takes the directory `data` of a store and an existing empty directory `to`, and returns a `Summary`. It writes `NNNNNNNN.log.tmp` in `to` with mode 0600 and reads at most the bytes that the segment holds when the read starts. It cuts the file at the last marker, syncs it, verifies it, renames it to the segment's name, and syncs `to`. A failure removes the temporary file and the segment's name from `to`.

`store.Verify(directory)` returns a `Summary` for a directory that holds one whole segment. It returns an error for a segment that damage or an unfinished commit leaves, and for a directory that holds another number of segments.
