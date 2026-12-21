# Durability

The store makes one claim: an acknowledged commit is present after a power cut or an I/O error, or the store refuses to open. A commit is acknowledged when `Update` returns nil. The claim rests on the two syncs of each commit and on the checksums of every record and value (see [Log Format and Replay](format.md)). `go test ./store` runs the tests, except the two that need a prepared file system, and runs each fuzz target on its seed inputs. The workflow runs the rest.

## Tests on a model of the disk

The tests replace the file system with one in memory that records every operation and knows which bytes a sync made durable.

- `TestPowerCutPoints` cuts the power after every prefix of the operations of three workloads. After a cut, each operation that no sync covered is lost, kept, or partly written: a write keeps its first bytes at several lengths, or its length without its bytes, and a rename or a removal that no directory sync covered is lost or kept. The test enumerates the combinations, and samples them past a limit. Each resulting disk must open with the contents after the last acknowledged commit or after the commit that the cut interrupted. Where the recovery of such a disk writes, the test cuts the power a second time during that recovery, at a sample of the combinations.
- `TestPowerCutPointsFindLoss` is the control. It runs the same enumeration on a store whose sync does nothing and requires the enumeration to fail.
- `TestKillThenPowerCut` stops the process after every operation, restarts it with the page cache intact, and cuts the power during that restart.
- `TestFaultInjection` makes each call of the file system fail in turn, once alone and once together with every later call of its name. The faults are an I/O error on a write, a sync, a rename, a directory sync, a truncation, an open, a removal, a read, a positioned read, and a directory read, a write that stores half of its bytes, a write on a full disk, and a rename that takes effect and returns an error. The store must follow its rules for a failed write or sync (see [Log Format and Replay](format.md)) and keep each acknowledged commit through a restart and through a power cut.
- `TestFailedCompaction` injects the same faults at each call of one compaction, then commits and compacts again.
- `TestRestartAfterFailedSync` restarts the process after a failed sync, so the new process reads the unsynced record from the page cache and commits after it. After a power cut the store must refuse to open or hold every acknowledged commit.
- `TestDamagedValue` flips a bit of a stored value under a running store. A get and a scan of that key return an error, the other keys read, a compaction fails and leaves the directory as it was, and a new store refuses to open.
- `TestDamagedMiddle` flips each bit of every record's header in a valid log, and the first bit of each payload. The store must refuse each log or hold every record.
- `TestModel` applies random commits, reads, compactions, reopens, backups, and power cuts to the store and to a map and compares the two. Each backup must restore to the map's keys, values, versions, and sequence number at that point and still do so at the run's end, and after a power cut the backup of the page cache must hold the map or the commit that the cut interrupted. `TestVersionsSurviveCompactionsAndRestarts` does the same for each key's version.
- The `TestVerify` tests give `Verify` whole logs, each way a log can end away from a marker, every flipped bit of every header and the first bit of every payload, a put whose value checksum fails, and directories that hold two segments or none, and compare its answer with the second reading of the format below.
- The `TestBackup` tests that take no step between calls copy whole logs, stop at the last marker for each kind of tail, refuse damaged logs, require an empty destination, and take the newest of two segments.
- `TestBackupBetweenCalls` runs one step of a workload, a commit, a compaction, or a reopen, before each call that a backup makes to the source, and requires the backup to hold the state that the source had when the backup took the size of its segment (see [Backup](backup.md)).
- `TestBackupPowerCut` cuts the power after each operation that a backup writes to its destination. A state that the cut leaves holds the temporary file, or the final file that verifies, and every state after the backup returned holds the final file.
- `TestBackupFaults` makes each call that a backup makes to its source and to its destination fail in turn, alone and with every later call of its name, and on the destination again with every removal failing. A failed backup leaves its destination empty, or the temporary file and a final file that verifies when a removal failed, and the source store commits and reopens afterwards.
- `TestBackupCommandBesideAWritingServer` runs `gologdb backup` seven times while eight clients write to a server past a compaction. Each backup must print the line that `gologdb verify` prints, match its file's SHA-256, and open under a second server that holds every put that the backup's sequence number covers. `TestBackupAndVerifyCommandsRefuse` gives both commands a directory that holds a file, a missing directory, a damaged backup, a truncated backup, and wrong command lines.
- `TestLinearizable` runs concurrent clients beside compactions and has [porcupine](https://github.com/anishathalye/porcupine) search for an order of their calls that a map explains.
- `TestRangeLinearizable` and `TestConcurrentRangeOperationsSeeALinearizableHistory` run concurrent clients over eight keys with range scans and range deletes in the store and in the server, and porcupine searches for an order that a map of the eight keys explains.

## Fuzz targets

A second reading of the format, written apart from the store's replay, says for any bytes whether they are a valid log, a log with an interrupted commit at its end, or a damaged log, and what a valid log holds. `FuzzReplay` gives the store arbitrary bytes, `FuzzReplayFramed` gives it arbitrary payloads under valid headers, and `FuzzMutatedLog` flips bits of a valid log, truncates it, and copies, exchanges, and removes its records. `FuzzVerify` gives `Verify` arbitrary bytes, and it must accept exactly the logs that the second reading finds whole and ending at a marker. `FuzzBackupMutatedLog` gives a backup the mutated logs that `FuzzMutatedLog` makes. The store must agree with the second reading on every input, and it must allocate memory in proportion to the log's size. The workflow runs each target for 60 seconds.

## Tests on real file systems

A second process, the writer, commits without end and prints each commit's number after the store acknowledges it. A test stops the writer, cuts the power, restores it, and opens the store, which must hold the commits up to the last printed number or the one after it. Every second round cuts the power just after a compaction starts. The writer also backs the store up every 20 to 120 ms and prints each backup that has returned. Its sequence number must lie between the last commit that the writer acknowledged before the backup started and the one after the last that it acknowledged when the backup ended. After the cut, each printed backup must verify with the summary that the writer printed and must open as the store after that many commits (see [Backup](backup.md)).

- `TestKillOnDisk` kills the writer and leaves the power on.
- `TestPowerCutFlakey` puts an ext4 or XFS file system on a loop device under the kernel's dm-flakey target. Its cut makes the device report every write as done and discard it, and the unmount that follows writes the page cache into that device. The workflow runs it as root on both file systems, and runs it again with a second cut in each round, which in half of the rounds falls while the store opens.
- `TestPowerCutLazyFS` writes through a [LazyFS](https://github.com/dsrhaslab/lazyfs) mount, whose cut drops the data that only its cache holds. The test first checks that the mount loses an unsynced write and keeps a synced one.

After each of the last two tests, the workflow runs it again with a writer whose sync does nothing. That run must fail on a lost commit or a lost backup, which shows that the test can see one. A third run keeps the store's syncs and makes the sync of every backup do nothing. It must fail on a lost backup. The ext4 and LazyFS jobs run it. The workflow also requires each test's line of success, so a skipped test fails the job.

## Scope

The tests cut the power of a model of the disk, and of ext4 and XFS on the workflow's runner under dm-flakey and LazyFS.

The claim covers the bytes that the disk returns. The store verifies a record's checksum when it opens and a value's checksum when it reads the value.
