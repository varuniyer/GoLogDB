# Go Client

`client/` is a package of the server's module on Go's standard library. `Dialer{}.Dial(address, name, password)` connects over plain TCP. A `Dialer` whose `TLS` field holds a configuration connects over TLS, and `TLSConfiguration(file)` returns one that trusts the certificates of that file alone.

The methods map to the operations of [Protocol](protocol.md): `Get`, `Version`, `GetIfVersionDiffers`, `MultiGet`, `Scan`, `ScanRange`, `Count`, `CountByDelimiter`, `CountByLength`, `Put`, `PutMany`, `Delete`, `PutReturningPrevious`, `DeleteReturningPrevious`, `DeleteRange`, `Transaction`, `Lease`, `Sequence`, `SetCredential`, `DeleteCredential`, `ListCredentials`, `DeleteProjectKeys`, and `SetCompressionDictionary`. `Scan` and `ScanRange` return an iterator over the entries, which fetches them a page at a time. `PrefixEnd` returns the end key of a prefix's range.

## Errors

A reply whose status is another one than OK or Refused is a `*ServerError` with the status. Status 10 is a `*TooFewReplicas`, and status 11 is an `*UnconfirmedWrite` that holds the commit's sequence number. Both unwrap to a `*ServerError`. [Python Client](python-client.md#synchronous-writes) states what each status means for the write.

## Options

`ScanOptions.Limit`, `ScanOptions.Cursor`, and the limit of `DeleteRange` are pointers, such as `new(uint32(10))`. The end of `ScanRange`, `DeleteRange`, and `RangeCondition` is a pointer too.
