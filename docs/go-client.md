# Go Client

`client/` is a package of the server's module on Go's standard library. `Dialer{}.Dial(address, name, password)` connects over plain TCP. A `Dialer` whose `TLS` field holds a configuration connects over TLS, and `TLSConfiguration(file)` returns one that trusts the certificates of that file alone. The `Wrap` field wraps the TCP connection below TLS, for example to count its bytes.

The methods map to the operations of [Protocol](protocol.md): `Get`, `Version`, `GetIfVersionDiffers`, `MultiGet`, `Scan`, `ScanRange`, `Count`, `CountByDelimiter`, `CountByLength`, `Put`, `PutMany`, `Delete`, `PutReturningPrevious`, `DeleteReturningPrevious`, `DeleteRange`, `Transaction`, `Lease`, `Sequence`, `SetCredential`, `DeleteCredential`, `ListCredentials`, `DeleteProjectKeys`, and `SetCompressionDictionary`. `Scan` and `ScanRange` return an iterator over the entries, which fetches them a page at a time. `PrefixEnd` returns the end key of a prefix's range.

## Errors

A reply whose status is another one than OK or Refused is a `*ServerError` with the status. Status 10 is a `*TooFewReplicas`, and status 11 is an `*UnconfirmedWrite` that holds the commit's sequence number. Both unwrap to a `*ServerError`. [Python Client](python-client.md#synchronous-writes) states what each status means for the write.

## Read Set

`Client.NewReadSetTransaction` returns a read set, and `Client.RunReadSetTransaction(attempts, function)` runs a function with a new one until its commit succeeds. The read set records and sends the conditions that [Python Client](python-client.md#read-set) lists. A refusal is `ErrReadSetChanged`. A call of `Commit(false)` sends writes, and `Commit(true)` also sends the conditions of a read set that holds only reads.

```go
err := connection.RunReadSetTransaction(10, func(readSet *client.ReadSetTransaction) error {
	balances := map[string]int{}
	for entry, err := range readSet.Scan([]byte("account/"), client.ScanOptions{}) {
		if err != nil {
			return err
		}
		balances[string(entry.Key)], err = strconv.Atoi(string(entry.Value))
		if err != nil {
			return err
		}
	}
	readSet.Put([]byte("account/a"), strconv.AppendInt(nil, int64(balances["account/a"]-1), 10))
	readSet.Put([]byte("account/b"), strconv.AppendInt(nil, int64(balances["account/b"]+1), 10))
	return nil
})
```

## Options

`ScanOptions.Limit`, `ScanOptions.Cursor`, and the limit of `DeleteRange` are pointers, such as `new(uint32(10))`. The end of `ScanRange`, `DeleteRange`, and `RangeCondition` is a pointer too.
