# Python Client

`clients/python/gologdb.py` is one module on Python's standard library. A `Client` is one connection that logs in with one credential, and its methods map to the operations of [Protocol](protocol.md): `get`, `version`, `get_if_version_differs`, `multi_get`, `scan`, `scan_range`, `count`, `count_by_delimiter`, `count_by_length`, `put`, `put_many`, `delete`, `put_returning_previous`, `delete_returning_previous`, `delete_range`, `transaction`, `lease`, `sequence`, and the administrative calls. A reply whose status is another one than OK or Refused raises `ServerError` with the status.

## Transaction Conditions

`transaction(conditions, effects)` takes `AtVersion(key, version)`, `Absent(key)`, `AtValue(key, value)`, and `RangeCondition(start, end, sequence)` conditions and the effects `Put`, `Delete`, and `Add`, and returns `None` when a condition fails. `AtValue` holds while the key holds exactly that value, so `transaction([AtValue(key, value)], [Delete(key)])` deletes a key only while it holds the value. A read set records versions, absence, and range conditions, and its requests carry only those.

## Previous Values

`put_returning_previous(key, value)` and `delete_returning_previous(key)` send operations 12 and 13 and return `Previous(version, entry)`. The `version` is the new version of a put or the sequence number of a delete. The `entry` is an `Entry` that holds the key, the replaced value, and that value's version, or `None` when the key held no value. A reply of Invalid, which the limit of one commit's previous values causes, raises `ServerError` with status 7.

## Read Set

A read set is a transaction whose conditions the client builds from the reads that the caller makes. `Client.read_set_transaction()` returns the read set as a context manager. Its `get`, `version`, `multi_get`, `scan`, `scan_range`, `count`, `count_by_delimiter`, and `count_by_length` read as the client's methods of the same names do and record what they read. Its `put`, `delete`, and `add` hold back writes. The exit sends one transaction request, which applies the writes only while every recorded read still holds, and raises `ReadSetChanged` when the server refuses it.

```python
def move(read_set: gologdb.ReadSetTransaction) -> None:
    balances = {entry.key: int(entry.value or b"0") for entry in read_set.scan(b"account/")}
    read_set.put(b"account/a", b"%d" % (balances[b"account/a"] - 1))
    read_set.put(b"account/b", b"%d" % (balances[b"account/b"] + 1))

client.run_read_set_transaction(move, attempts=10)
```

`run_read_set_transaction(function, attempts)` calls the function with a new read set until its commit succeeds, and raises `ReadSetChanged` after `attempts` refused calls. Any other exception ends the loop at once and sends nothing.

The conditions that the read set sends are these.

- A `get`, `version`, or `multi_get` of a key records an `AtVersion` condition for the version that it read, or `Absent` for a key that the project lacked. A key that reads two versions in one read set raises `ReadSetChanged` at the second read.
- A `scan` or `scan_range` records a `RangeCondition` with the sequence number of the first reply that it received.
- A count records a `RangeCondition` for its prefix with the sequence number that operation 11 returned in the same set of pipelined requests.
- The range of a scan that the caller read to its end is the whole range. The range of a scan that the caller stopped ends at the last key that the caller took.
- A key that the read set wrote reads from the held writes and records nothing. The read of a key with a held `add` raises `ValueError`, because the server computes its sum at the commit. A scan or count reads the committed state and leaves out the held writes.
- One request holds at most `MAX_RANGE_CONDITIONS` range conditions and `MAX_KEY_CONDITIONS` key conditions, and the commit raises `ValueError` before it sends a read set that holds more. Equal ranges share one condition.

At its exit, a read set that holds only reads ends without a request. `commit(check_reads=True)` sends the conditions without writes, and the server answers whether the reads still hold.

A refused read set needs the whole function to run again, because the function's later reads depend on the earlier ones. A refusal also covers a read whose sequence number is below the server's minimum accepted sequence, so a long read set can fail without a change in its range.

## Synchronous Writes

A primary that waits for followers answers a write with status 10 or 11 (see [Protocol](protocol.md)). The client raises `TooFewFollowers` for status 10, and the write did not happen. It raises `UnconfirmedWrite` for status 11, and the write is committed, so a caller must not send it again unless the write is idempotent. `UnconfirmedWrite.sequence` is the commit's sequence number. Both are subclasses of `ServerError`.

## Tests

`test_gologdb.py` runs the client against the server's binary. `test_synchronous.py` runs a primary with a synchronous follower that stops and continues. `test_read_set.py` runs the read set against a stub server in the test file, which answers the requests that the read set sends, and compares each commit's outcome with a sequential model of the store.
