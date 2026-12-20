# Layout

- `store/` is the package. `filesystem.go` holds the calls that reach the disk, `record.go` the record format, `index.go` the index, `store.go` the open and its replay, `commit.go` the commit, `compaction.go` the compaction, and `get.go`, `scan.go`, `count.go`, `batch.go`, and `lease.go` the operations (see [Operations](operations.md)).
- The files in `store/` whose names end in `_test.go` hold the tests (see [Durability](durability.md)). `memfs_test.go` is the file system in memory, and `powercut_test.go` derives the disks that a power cut can leave.
- `power-cut-tests/` holds the two scripts that the workflow runs for the tests on real file systems.
- `.github/workflows/ci.yml` is the workflow. Each run installs the newest stable Go release and takes the newest version of every module, and go.mod's `go` line states the oldest Go that builds the code. Its jobs run the tests, the tests under the race detector, each fuzz target, and the power-cut tests on dm-flakey and on LazyFS. The test job fails when the store imports a package from outside Go's standard library. The tests import one module, porcupine.
