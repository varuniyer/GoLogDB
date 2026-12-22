# Backup

## What a Backup Is

A backup is the first bytes of the newest segment, through the last marker in it. The store appends to a segment and leaves every byte below its end as written, and a compaction writes a new segment and removes the old one with its bytes as they were. A reader therefore reads a consistent state while a server has the store open. It opens the segment read-only and leaves the directory lock to the server (see [Log Format and Replay](format.md)).

A backup keeps the segment's name, because the checksum of its first record continues from the segment's number. A backup ends at a marker, so it is a valid log whose sequence number is the one of the last commit before that marker.

A backup holds every commit that the store acknowledged before the read began (see [Commits](format.md#commits)) and can hold one more, a commit whose marker the page cache holds and that the store is still waiting to acknowledge. A power cut at that moment could leave the same state (see [Durability](durability.md)). A commit that the server answered with an error and logged as `A commit failed` is part of a backup when its marker reached the page cache.

## Go Functions

`store.Backup(data, to)` takes the directory `data` of a store and an existing empty directory `to`, and returns a `SegmentSummary`. It writes `NNNNNNNN.log.tmp` in `to` with mode 0600 and reads at most the bytes that the segment holds when the read starts. It cuts the file at the last marker, syncs it, verifies it, renames it to the segment's name, and syncs `to`. A failure removes the temporary file and the segment's name from `to`.

`store.Verify(directory)` returns a `SegmentSummary` for a directory that holds one whole segment. It returns an error for a segment that damage or an unfinished commit leaves, and for a directory that holds another number of segments.

## Commands

```
gologdb backup -data-directory /var/lib/gologdb -to /srv/backups/2026-12-21
gologdb verify /srv/backups/2026-12-21
```

`backup` takes the store's directory in `-data-directory` and an existing empty directory in `-to`. It runs beside a server that has the store open and beside a stopped server, and it reads the file system alone, so it needs the user that owns the segment (the segment's mode is 0600) or root. On success it prints one line to standard output, and `verify` prints the same line for a backup directory, so an operator compares the two after a transfer:

```
segment <number>, sequence <number>, <number> bytes, sha256 <64 hex digits>
```

The command syncs the backup's file and `-to`, so the operator syncs the parent of a `-to` directory that the operator just made. A failure logs one line to standard error and exits with status 1. A wrong command line prints its usage and exits with status 2. A stopped server's segment ends at a marker already, so its backup is the whole file.

## Restore

A backup holds only the segment, so the first open of a restored directory replays it whole, and its close writes an index file. A restore is a copy of the backup's file, with its name unchanged, into an empty directory that becomes a server's `-data-directory` directory. The server verifies every checksum when it opens the directory (see [Log Format and Replay](format.md)). A server that opens the backup directory itself appends its commits to the backup, so the restore copies first. The project credentials return with the data. The administrative password hash file and the TLS files lie outside the store, so each needs a backup of its own.

## What a Backup Contains

A backup holds every record of its segment:

- The backup holds each project's keys, values, and versions.
- The backup holds each project's credential, a password hash that allows offline guesses of the password (see [Credentials](credentials.md)).
- The backup holds each superseded and deleted value that no compaction has dropped. The segment grows to about four times the live data plus 64 MiB before a compaction is due (see [Operations](operations.md#compaction)), so a backup can be as large. A deletion reaches a backup when the operator discards that backup.

A backup is plaintext and keeps the mode 0600. It needs the protection of the data directory, such as an encrypted file system, or a tool like `age` run on its file.
