# Limits

- The index holds every key in memory with its value's place, so memory grows with the number of keys and their lengths. Values stay on the disk.
- `Open` reads the whole segment, so its time grows with the segment's size.
- Each commit costs two syncs of the file (see [Log Format and Replay](format.md)), whatever the number of changes it holds (see [Operations](operations.md)).
- A compaction copies every live value, and commits wait until it ends. Reads run beside a compaction until it replaces the segment.
- A read of a value is one positioned read of the file and one checksum.
- A commit's record is built in memory before it is written.
- The store runs on systems that have `flock`, which `Open` takes from Go's `syscall` package.
