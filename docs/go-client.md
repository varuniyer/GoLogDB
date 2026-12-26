# Go Client

`client/` is a package of the server's module on Go's standard library. `Dialer{}.Dial(address, name, password)` connects over plain TCP. A `Dialer` whose `TLS` field holds a configuration connects over TLS, and `TLSConfiguration(file)` returns one that trusts the certificates of that file alone.

The methods map to the operations of [Protocol](protocol.md): `Get`, `Version`, `GetIfVersionDiffers`, `Put`, `PutMany`, `Delete`, `PutReturningPrevious`, `DeleteReturningPrevious`, `Lease`, `Sequence`, `SetCredential`, and `SetCompressionDictionary`.

## Errors

A reply whose status is another one than OK or Refused is a `*ServerError` with the status. Status 10 is a `*TooFewReplicas`, and status 11 is an `*UnconfirmedWrite` that holds the commit's sequence number. Both unwrap to a `*ServerError`. [Python Client](python-client.md#synchronous-writes) states what each status means for the write.
