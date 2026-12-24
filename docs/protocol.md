# Protocol

A client speaks to the server over one TCP connection, inside TLS when the server has a certificate (see [Server](server.md)). This page states every byte of protocol version 1.

## Frames

Each side sends frames. A frame is a length of 4 bytes and then a body of that many bytes. Every integer on this page is unsigned and big-endian unless its row says signed. A byte string, written `bytes` below, is a length of 4 bytes and then that many bytes.

The client sends a first frame and then request frames. The server answers every frame with one reply frame, in the order in which the frames arrived. A request carries everything that the server needs to answer it, so a client may send many requests before it reads a reply. A client sends each frame whole.

A reply's body starts with a status byte:

| Status | Name | Meaning | The connection |
| --- | --- | --- | --- |
| 0 | OK | The server did what the request asked. The request's section lists the fields that follow. | stays open |
| 1 | Refused | A transaction's condition failed, or another owner holds a lease. Nothing changed. | stays open |
| 2 | Malformed | The frame's body is another sequence of bytes than its operation's fields. | ends |
| 3 | Forbidden | The operation belongs to the other type of credential (see [Credentials](credentials.md)). | stays open |
| 4 | Authentication failed | The first frame's name and password differ from every credential that the server admits. | ends |
| 5 | Unsupported version | The first frame names another version. One byte follows, the server's version. | ends |
| 6 | Too large | The frame's length is over the cap for its place (see [Limits](limits.md)). The server sends this reply before the body arrives. | ends |
| 7 | Invalid | The request's fields are well formed and name something outside what the operation works on. The rest of the body is a sentence in UTF-8. Nothing changed. | stays open |
| 8 | Failed | The store failed, and the server's log holds the error. A failed write is in the store or absent from it. | stays open |
| 9 | Replica | The server replicates from another server, and the request is a write or an administrative operation. Nothing changed. | stays open |
| 10 | Too Few Replicas | The server waits for replicas before it answers a write (see [Replication](replication.md#synchronous-mode)), and fewer than that many are up to date. Nothing changed, so the client may send the write again. | stays open |
| 11 | Unconfirmed | The write is committed on the server, and the server's timeout passed before the replicas that it waits for confirmed it. The rest of the body is the sequence number of the commit in 8 bytes. The write may be present or absent after a failover. | stays open |

After a reply whose row says that the connection ends, the server closes the connection, and the frames behind that one stay unanswered.

## First Frame

| Field | Content |
| --- | --- |
| 1 byte | the protocol version, 1 |
| bytes | the credential's name |
| bytes | the password |

The reply is the status alone, OK when the server logged the credential in.

## Keys and Versions

A key and a value are arbitrary bytes, and a key may be empty. Every key of a request is a key of the credential's project (see [Credentials](credentials.md)).

Every write that changes the store takes a sequence number of its own, and the numbers rise from 1 in the order of the writes. A key's version is the sequence number of the write that last put it, so two values of one key have two versions. A reply to a write carries the write's sequence number.

A request's body starts with the operation's byte. The sections below list the fields after it. A server answers Malformed to an operation that it does not define.

## Get, Operation 1

| Field | Content |
| --- | --- |
| bytes | the key |
| 1 byte | flags: 1 asks for the version without the value |
| 8 bytes | a version of the key whose value the client holds, or 0, which is below every key's version |

The OK reply holds 1 byte that is 1 when the project has the key and 0 otherwise. For a key that it has, the key's version follows in 8 bytes, then 1 byte that is 1 when a value follows, then the value as bytes. The value follows unless the flag is set or the key is at the request's version.

## Multi-Get, Operation 2

| Field | Content |
| --- | --- |
| 4 bytes | the number of keys |
| bytes, repeated | each key |

The OK reply holds 1 byte that is 1 when the reply answers only the first keys of the request, then the number of keys that it answers in 4 bytes, then one answer for each of them in the request's order: 1 byte that is 1 for a key that the project has, and for such a key its version in 8 bytes and its value as bytes. The reply answers at least one key, and it stops at its byte cap (see [Limits](limits.md)). The client asks for the remaining keys in another request. One reply reads one state of the store.

## Scan, Operation 3

| Field | Content |
| --- | --- |
| bytes | the prefix |
| 1 byte | flags: 1 leaves the values out, 2 scans from the last key to the first, 4 resumes after the cursor |
| bytes | the cursor, a key, which is empty unless the flags hold 4 |
| 4 bytes | the limit, the most entries to return |

A scan covers the keys that start with the prefix, in the order of their bytes or, with flag 2, in the reverse order. With flag 4 it covers only the keys that come after the cursor in the scan's order.

The OK reply holds 1 byte that is 1 when the scan's range holds a key behind the reply's last entry, then the number of entries in 4 bytes, then each entry: the key as bytes, the version in 8 bytes, and, unless flag 1 is set, the value as bytes. A reply ends at the limit or at its byte cap (see [Limits](limits.md)), whichever comes first. To continue, the client sends the scan again with flag 4 and the reply's last key as the cursor. One reply reads one state of the store, and the next reply reads the state at its own request.

## Range Scan, Operation 9

| Field | Content |
| --- | --- |
| bytes | the start key |
| bytes | the end key, which is empty for a range without an upper bound |
| 1 byte | the flags, as in Scan |
| bytes | the cursor, as in Scan |
| 4 bytes | the limit, as in Scan |

A range scan covers the keys from the start key up to but not including the end key, in the order of their bytes or, with flag 2, in the reverse order. A start key above the end key covers no key, and the reply is OK. The start and end keys follow the range rule of the credential's project (see [Credentials](credentials.md)).

The OK reply holds the store's sequence number at the state that the reply reads in 8 bytes, and then the fields of a Scan reply.

## Count, Operation 4

| Field | Content |
| --- | --- |
| bytes | the prefix |
| 1 byte | the grouping: 0 for one count, 1 for groups by a delimiter, 2 for groups by a length |
| 4 bytes | the grouping's parameter: 0 for grouping 0, the delimiter's byte value for grouping 1, the length for grouping 2 |

With grouping 0 the OK reply holds the number of keys that start with the prefix, in 8 bytes. Otherwise it holds the number of groups in 4 bytes and then each group in key order: the group as bytes and its number of keys in 8 bytes. With grouping 1 a key's group is the key through the first delimiter byte after the prefix, or the whole key when the delimiter is absent after the prefix. With grouping 2 a key's group is its first bytes up to the length, or the whole of a shorter key. A count reads keys from the tree and from the changes in memory, and it takes the tree's subtree totals where it can.

## Put, Operation 5

| Field | Content |
| --- | --- |
| bytes | the key |
| bytes | the value |

The OK reply holds the key's new version in 8 bytes.

## Delete, Operation 6

| Field | Content |
| --- | --- |
| bytes | the key |

The OK reply holds the write's sequence number in 8 bytes. The reply is the same for a key that the project lacks.

## Transaction, Operation 7

| Field | Content |
| --- | --- |
| 4 bytes | the number of conditions |
| repeated | each condition: the key as bytes, 1 byte for its type, then 8 bytes that hold the version of a version condition, 0 for absence and for a value, and the sequence number of a range condition, then for the type 2 the end key as bytes and for the type 3 the value as bytes |
| 4 bytes | the number of effects |
| repeated | each effect: 1 byte for its type, the key as bytes, and the type's field |

A condition's type is 0 for a version, 1 for absence, 2 for a range, and 3 for a value. A condition for a version holds when the project has the key at that version, a condition for absence holds when the project lacks the key, and a condition for a value holds when the project has the key with exactly that value. [Operations](operations.md#writes) states what an absent key holds and how much a condition reads. A write earlier in the same commit counts, so a pipelined put followed by a transaction that conditions on its value sees the put. A condition for a range holds as [Operations](operations.md#conditions-on-a-range) states over the range that Range Scan defines. The sequence number comes from a reply that reads the range, such as the Range Scan reply. The effect types are:

| Type | Effect | Field after the key |
| --- | --- | --- |
| 0 | puts the key | the value as bytes |
| 1 | deletes the key | the effect ends at the key |
| 2 | adds to the counter under the key | the amount in 8 bytes, signed |

A counter is a value that holds a signed 64-bit integer in decimal digits, and a key that the project lacks counts as 0. The server checks the conditions and applies the effects in order as one write, so every effect or none reaches the store, and each key that the transaction puts takes the write's sequence number as its version.

The OK reply holds the write's sequence number in 8 bytes, then the number of additions in 4 bytes, then the sum of each addition in the effects' order, each in 8 bytes, signed. A transaction without effects changes nothing, and the number in its reply is free for the next write. The reply is Refused when a condition fails, a range condition included. It is Invalid when an addition's key holds another value than a counter or the sum leaves the 64-bit range, when a range condition names a sequence number after the store's last commit, and when the transaction exceeds a cap on its conditions (see [Limits](limits.md)).

## Lease, Operation 8

| Field | Content |
| --- | --- |
| bytes | the key |
| bytes | the owner |
| 8 bytes | the duration in milliseconds, at most 31,536,000,000, which is 365 days |

The server gives the key's lease to the owner when the project lacks the key, the lease under it expired, or the owner already holds it. The lease then expires one duration after the server's reading of its clock for the write. The OK reply holds that expiry in 8 bytes, as nanoseconds since the Unix epoch. The Refused reply holds the present holder's expiry in the same form.

The server reads its clock once for all the writes that it commits together, so every lease of a commit counts from one instant. A client compares the expiries that the server returned with each other, and it leaves its own clock out of every comparison.

The key's value is the expiry in 8 bytes and then the owner, which a Get returns and a Put or a Delete replaces. The reply is Invalid when the key holds a value of fewer than 8 bytes.

## Range Delete, Operation 10

| Field | Content |
| --- | --- |
| bytes | the start key |
| bytes | the end key, which is empty for a range without an upper bound |
| 4 bytes | the limit, the most keys to delete |

The server deletes the first keys of the range in the order of their bytes, up to the lower of the limit and the server's cap (see [Limits](limits.md)), in one write. The range is the one of Range Scan.

The OK reply holds the write's sequence number in 8 bytes, the number of deleted keys in 8 bytes, 1 byte that is 1 when the range holds more keys, and the last deleted key as bytes, which is meaningful when the number of deleted keys is above 0. A write that deletes no key changes nothing, as a transaction without effects does. To delete a longer range, the client sends the request again with the start key set to the last deleted key and a zero byte. A key put into the range after that key is deleted by a later request, and a key put before it stays.

## Sequence, Operation 11

The request holds no field after the operation's byte. The OK reply holds the sequence number of the last commit that the state it reads includes, in 8 bytes, which is 0 for a store without a commit. A client reads it before a count and conditions a later transaction on it (see [Transaction](#transaction-operation-7)). A replica answers with the sequence number of its own state.

## Put Returning Previous, Operation 12

The request holds the fields of Put. The write is the one that Put makes.

The OK reply starts with the key's new version in 8 bytes, as Put's does. Then 1 byte is 1 when the key held a value just before this write. For such a key, the previous value's version follows in 8 bytes, and then its bytes. "Just before" is in commit order, so a write earlier in the same commit counts. The reply is Invalid when the commit's returned previous values pass the limit of [Limits](limits.md).

## Delete Returning Previous, Operation 13

The request holds the fields of Delete. The write is the one that Delete makes, so a key that the project lacks still takes a sequence number and leaves a deleted key.

The OK reply holds the write's sequence number in 8 bytes, as Delete's does, then the previous value as Put Returning Previous states it.

## Administrative Operations

The administrative credential alone may send these five, and they are all that it may send (see [Credentials](credentials.md)).

| Operation | Fields | OK reply |
| --- | --- | --- |
| 16, set a credential | the project's name as bytes, the password as bytes | the status alone |
| 17, delete a credential | the project's name as bytes | 1 byte that is 1 when the credential existed |
| 18, list the credentials | the body ends at the operation's byte | the number of names in 4 bytes, then each name as bytes, in order |
| 19, delete a project's keys | the project's name as bytes | the number of deleted keys in 8 bytes |
| 22, set a compression dictionary | the dictionary's number in 4 bytes, its bytes as bytes | the status alone |

The reply is Invalid when a name breaks the rule for names, and for operation 19 when the project has a credential. For operation 22 the reply is Invalid when the dictionary's number or size breaks the rules of [Dictionaries](format.md#dictionaries).

## Stream, Operation 20

A replica sends this operation (see [Credentials](credentials.md) and [Replication](replication.md)).

| Field | Content |
| --- | --- |
| 4 bytes | the segment's number, or 4,294,967,295 for a checkpoint |
| 8 bytes | the offset in that segment, or in the checkpoint's image |
| bytes | the last 12 bytes of the segment before the offset, or zero bytes at offset 0 and for a checkpoint |

The OK reply holds a state in 1 byte, a segment number in 4 bytes, a size in 8 bytes, a sequence number in 8 bytes, and the data as bytes. The states are 0, data, 1, trimmed log, and 2, diverged.

- State 0 carries whole records of the named segment that start at the offset and end at or before the size, which is that segment's committed size, and the sequence number is the primary's last. A request at the end of an earlier segment gets the records from offset 0 of the next one. The reply's data is empty when the offset equals the size of the current segment after the wait.
- State 1 answers a request for a segment that the primary's log has trimmed. Its data field is empty, and the replica then requests a checkpoint.
- State 2 answers a request for a segment after the current one, an offset past the segment's size or from 1 to 11, a tail at offset 0, a tail other than 12 bytes at a positive offset, or a tail that differs from the primary's bytes before the offset. Its data field is empty.

A request for a checkpoint gets state 0 and a part of the checkpoint's image from the offset. The image is the pages of the tree that the checkpoint covers, followed by the value files that it names in the order of its meta data. The segment is the one that follows the checkpoint, the size is the image's size, and the sequence number is the checkpoint's. A request at offset 0 takes the last checkpoint, and the later requests of the connection continue that one. The primary keeps that checkpoint's pages, its value files, and the log after it until the connection ends or requests the log. The reply is Failed for an offset past the image's size.

The server holds a request for the log that would carry an empty data field for at most 5 seconds, and it answers at once when a commit or a new segment arrives.

The reply is Malformed for a tail of another length than 0 or 12 bytes. A reply holds at most one chunk (see [Limits](limits.md)).

## Synchronous Stream, Operation 21

A replica that the primary counts for its writes sends this operation in place of operation 20 (see [Credentials](credentials.md) and [Replication](replication.md#synchronous-mode)).

| Field | Content |
| --- | --- |
| the fields of operation 20 | the segment, the offset, and the tail |
| 16 bytes | the replica's identity, random bytes that its first start made |
| 8 bytes | the sequence number of the replica's own stored log, which the replica has synced |

The OK reply holds the fields of operation 20, and then 1 byte for the replica's state, 4 bytes for the number of replicas that a write waits for, and 4 bytes for the number of replicas that the primary counts. The states are 0, not counted, 1, behind, and 2, up to date. A primary that waits for zero replicas answers 0 in all three fields.

The reply is Malformed for a tail of another length than 0 or 12 bytes and for a body that holds fewer or more bytes than the fields.
