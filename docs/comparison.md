# Comparison

This page holds the definitions, the sources, and the deployment facts behind the README's comparison table (see [README](../README.md)). Every source below was read on 2026-12-21 UTC.

## Versions

| Store | Version | What was read |
| --- | --- | --- |
| gologdb | this repository's `main` | the pages of docs/ named in the gologdb table |
| etcd | v3.7.5 | `rpc.proto`, `kv.proto`, and `auth.proto` at that tag, and the quickstart and hardware pages of the v3.7 documentation at commit `d9d123f` of etcd-io/website |
| FoundationDB | 8.0.1 | the documentation's source at that tag, which GitHub marks a prerelease |
| NATS | nats-server v2.15.4 and nats.go v1.56.0 | `jetstream/kv.go` at nats.go v1.56.0, ADR-8 at commit `f1d30a5` of nats-architecture-and-design, and nats.docs at commit `f115bec` |
| TiKV | v8.5.8 | `etc/config-template.toml` and `README.md` at that tag, and kvproto at commit `07aa8c6`, the revision that `Cargo.lock` of that tag names |

## Rows

A row is one fact. A cell is ✅ when a source states the fact for the store and ❌ otherwise, after the store's whole list of operations and fields was read.

### Reads

- Multi-key get means that one request names several keys and returns their entries.
- Version with a read means that a read of a key returns the key's version.
- Get that skips an unchanged value means that one request carries a version and returns the value only when the key's version differs.

### Scans

- Prefix scan means that a request returns the keys that start with a given byte string.
- Scan without values means that a scan returns keys alone.
- Scan limit means that a scan takes the most entries to return.
- Reverse scan means that a scan returns the keys from the last to the first.
- Scan from a given key means that a scan can start after a key that the caller names.
- More-keys flag means that the reply of a scan says whether more keys follow.

### Counts

- Count under a prefix means that a request returns the number of keys in a range.
- Count grouped by a delimiter means that a request returns a count for each group of keys that share the text up to a delimiter.
- Count grouped by a length means that a request returns a count for each group of keys that share their first bytes up to a length.

### Writes

- Multi-key writes apply together means that one request writes several keys, and either all of its writes apply or none.
- Condition on a key's version means that a write names a key's version and fails when the key has another.
- Condition on a key's absence means that a write states that a key must be absent and fails when the key exists.
- Delete in the batch means that a delete is one of the writes that apply together.
- Add in the batch means that an addition to a counter is one of the writes that apply together.
- Conflict check of reads means that a commit fails when another write changed a key that the transaction read.
- Delete of a prefix means that one request deletes every key under a prefix that the caller names.

### Leases

- Put with a time to live means that one write sets the key's time to live.
- Expiry instant in the reply means that the reply gives the instant at which the lease expires.

### Credentials

- Credentials limited to a prefix means that a login reaches only the keys under a prefix.

### Servers

- Replication means that the server copies its data to other servers.

## Deployment

The README leaves out facts that are values and not properties.

| Store | Language | How the documented server runs | Source |
| --- | --- | --- | --- |
| gologdb | Go | one program, `gologdb` | [Server](server.md) |
| etcd | Go | one program, `etcd`, as "a single-member cluster" | [quickstart L7](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/quickstart.md?plain=1#L7) |
| FoundationDB | C++ | `fdbserver` "run and monitored" by the `fdbmonitor` daemon | [configuration.rst L183](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L183) |
| NATS | Go | one program, `nats-server -js`, with JetStream "built into the NATS server" | [getting started L3](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/using-nats/jetstream/getting_started/README.md?plain=1#L3) |
| TiKV | Rust | "run separately with PD, which is the minimal deployment required" | [README L83](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L83) |

The languages are the primary languages that GitHub reports for each repository.

## gologdb

| Row | Cell | Source |
| --- | --- | --- |
| Multi-key get | ✅ | [Protocol](protocol.md), Multi-Get, Operation 2 |
| Version with a read | ✅ | [Protocol](protocol.md), Get, Operation 1, the version in the reply |
| Get that skips an unchanged value | ✅ | [Protocol](protocol.md), Get, Operation 1, the version of the key whose value the client holds |
| Prefix scan | ✅ | [Protocol](protocol.md), Scan, Operation 3 |
| Scan without values | ✅ | [Protocol](protocol.md), Scan, flag 1 |
| Scan limit | ✅ | [Protocol](protocol.md), Scan, the limit field |
| Reverse scan | ✅ | [Protocol](protocol.md), Scan, flag 2 |
| Scan from a given key | ✅ | [Protocol](protocol.md), Scan, flag 4 and the cursor |
| More-keys flag | ✅ | [Protocol](protocol.md), Scan, the reply's first byte |
| Count under a prefix | ✅ | [Protocol](protocol.md), Count, grouping 0 |
| Count grouped by a delimiter | ✅ | [Protocol](protocol.md), Count, grouping 1 |
| Count grouped by a length | ✅ | [Protocol](protocol.md), Count, grouping 2 |
| Multi-key writes apply together | ✅ | [Protocol](protocol.md), Transaction, Operation 7, "as one write" |
| Condition on a key's version | ✅ | [Protocol](protocol.md), Transaction, Operation 7, a condition for a version |
| Condition on a key's absence | ✅ | [Protocol](protocol.md), Transaction, Operation 7, a condition for absence |
| Delete in the batch | ✅ | [Protocol](protocol.md), Transaction, Operation 7, effect type 1 |
| Add in the batch | ✅ | [Protocol](protocol.md), Transaction, Operation 7, effect type 2 |
| Conflict check of reads | ❌ | [Operations](operations.md), Writes, where `Batch` conditions name a key and a version |
| Delete of a prefix | ❌ | [Protocol](protocol.md), Delete, Operation 6, which takes one key |
| Put with a time to live | ✅ | [Protocol](protocol.md), Lease, Operation 8, the duration |
| Expiry instant in the reply | ✅ | [Protocol](protocol.md), Lease, Operation 8, the OK reply |
| Credentials limited to a prefix | ✅ | [Credentials](credentials.md), Projects |
| Replication | ❌ | [Server](server.md), a server serves one store's directory |

## etcd

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-key get | ✅ | [rpc.proto L579](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L579) and [rpc.proto L663](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L663) | `RequestOp` holds `request_range`, and `TxnRequest` takes a list of requests |
| Version with a read | ✅ | [kv.proto L13](https://github.com/etcd-io/etcd/blob/v3.7.5/api/mvccpb/kv.proto#L13) | `version` and `mod_revision` in `KeyValue` |
| Get that skips an unchanged value | ✅ | [rpc.proto L602](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L602) and [rpc.proto L663](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L663) | `Compare` with `NOT_EQUAL` on `VERSION`, and a `Range` in `success` |
| Prefix scan | ✅ | [rpc.proto L450](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L450) | `range_end` as "all keys prefixed with key" |
| Scan without values | ✅ | [rpc.proto L482](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L482) | `keys_only` |
| Scan limit | ✅ | [rpc.proto L462](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L462) | `limit` |
| Reverse scan | ✅ | [rpc.proto L437](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L437) | `sort_order` with `DESCEND` |
| Scan from a given key | ✅ | [rpc.proto L450](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L450) | `key` as the range's first key |
| More-keys flag | ✅ | [rpc.proto L512](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L512) | `more` |
| Count under a prefix | ✅ | [rpc.proto L485](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L485) | "returns only the count of the keys in the range" |
| Count grouped by a delimiter | ❌ | [rpc.proto L485](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L485) | `RangeRequest` with `count_only` returns one count for the range |
| Count grouped by a length | ❌ | [rpc.proto L485](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L485) | `count_only` returns one count for the range |
| Multi-key writes apply together | ✅ | [rpc.proto L650](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L650) | "A MultiOp is applied atomically" |
| Condition on a key's version | ✅ | [rpc.proto L602](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L602) | `Compare` on `VERSION` |
| Condition on a key's absence | ✅ | [kv.proto L13](https://github.com/etcd-io/etcd/blob/v3.7.5/api/mvccpb/kv.proto#L13) | a deleted key's version resets "to zero", which `Compare` tests |
| Delete in the batch | ✅ | [rpc.proto L579](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L579) | `request_delete_range` |
| Add in the batch | ❌ | [rpc.proto L579](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L579) | `RequestOp` holds range, put, delete range, and txn requests |
| Conflict check of reads | ❌ | [rpc.proto L602](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L602) | `Compare` names each key that the request tests |
| Delete of a prefix | ✅ | [rpc.proto L552](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L552) | `DeleteRangeRequest` with `range_end` |
| Put with a time to live | ❌ | [rpc.proto L527](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L527) | `PutRequest.lease` names a lease ID that an earlier call grants |
| Expiry instant in the reply | ❌ | [rpc.proto L869](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L869) | `LeaseGrantRequest` returns a TTL in seconds |
| Credentials limited to a prefix | ✅ | [auth.proto L19](https://github.com/etcd-io/etcd/blob/v3.7.5/api/authpb/auth.proto#L19) and [rpc.proto L1312](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L1312) | `Permission` with `key` and `range_end` |
| Replication | ✅ | [hardware page](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/op-guide/hardware.md?plain=1#L24) | "a majority of etcd cluster members must write every request" |

## FoundationDB

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-key get | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` takes one key, and `get_range` takes a range |
| Version with a read | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` returns the value alone |
| Get that skips an unchanged value | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` returns the value for a key |
| Prefix scan | ✅ | [api-python.rst L855](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L855) | `get_range_startswith` |
| Scan without values | ❌ | [api-c.rst L859](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-c.rst#L859) | `fdb_transaction_get_range` returns keys with their values |
| Scan limit | ✅ | [api-python.rst L855](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L855) | `limit` |
| Reverse scan | ✅ | [api-python.rst L855](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L855) | `reverse` |
| Scan from a given key | ✅ | [api-python.rst L287](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L287) | `KeySelector.first_greater_than` |
| More-keys flag | ✅ | [api-c.rst L373](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-c.rst#L373) | `out_more` |
| Count under a prefix | ❌ | [api-python.rst L1133](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L1133) | `get_estimated_range_size_bytes` returns bytes |
| Count grouped by a delimiter | ❌ | [api-python.rst L835](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L835) | `get_range` returns pairs |
| Count grouped by a length | ❌ | [api-python.rst L835](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L835) | `get_range` returns pairs |
| Multi-key writes apply together | ✅ | [developer-guide.rst L362](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/developer-guide.rst#L362) | "Either all of the writes in the transaction happen, or none of them happen." |
| Condition on a key's version | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` returns the value alone |
| Condition on a key's absence | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.set` and `Transaction.clear` act on a key without a condition |
| Delete in the batch | ✅ | [api-python.rst L922](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L922) | `Transaction.clear` |
| Add in the batch | ✅ | [api-python.rst L968](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L968) | `Transaction.add` |
| Conflict check of reads | ✅ | [developer-guide.rst L373](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/developer-guide.rst#L373) | "no value read by a transaction has been modified by another transaction since the read occurred" |
| Delete of a prefix | ✅ | [api-python.rst L940](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L940) | `clear_range_startswith` |
| Put with a time to live | ❌ | [api-python.rst L915](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L915) | `Transaction.set` takes a key and a value |
| Expiry instant in the reply | ❌ | [api-python.rst L915](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L915) | `Transaction.set` takes a key and a value |
| Credentials limited to a prefix | ❌ | [release-notes-800.rst L52](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/release-notes/release-notes-800.rst#L52) | "Removed the experimental multitenancy and metacluster features" |
| Replication | ✅ | [configuration.rst L416](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L416) | "FoundationDB replicates data to three machines" |

## NATS

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-key get | ❌ | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) and [ADR-8 L112](https://github.com/nats-io/nats-architecture-and-design/blob/f1d30a50839016f75dab0522db20f7723e7e1287/adr/ADR-8.md?plain=1#L112) | `Get` takes one key |
| Version with a read | ✅ | [kv.go L368](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L368) | `Revision()` of an entry |
| Get that skips an unchanged value | ❌ | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) | `Get` and `GetRevision` return the entry |
| Prefix scan | ❌ | [subjects L25](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/nats-concepts/subjects.md?plain=1#L25) and [kv.go L191](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L191) | wildcards "take the place of one or more elements in a dot-separated subject", and `ListKeysFiltered` takes subject filters |
| Scan without values | ✅ | [kv.go L191](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L191) | `ListKeysFiltered` returns key names |
| Scan limit | ❌ | [kv.go L180](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L180) | `Keys` and `ListKeys` return every key |
| Reverse scan | ❌ | [kv.go L180](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L180) | `Keys` and `ListKeys` return keys in one order |
| Scan from a given key | ❌ | [kv.go L180](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L180) | `Keys` and `ListKeys` start at the first key |
| More-keys flag | ❌ | [kv.go L180](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L180) | `Keys` returns the whole list of names |
| Count under a prefix | ❌ | [kv.go L316](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L316) | `Values` counts "how many messages are in the bucket" |
| Count grouped by a delimiter | ❌ | [kv.go L316](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L316) | `Status` returns one count for the bucket |
| Count grouped by a length | ❌ | [kv.go L316](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L316) | `Status` returns one count for the bucket |
| Multi-key writes apply together | ❌ | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) | `Put`, `Create`, `Update`, and `Delete` take one key |
| Condition on a key's version | ✅ | [kv.go L129](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L129) | `Update` with the expected revision |
| Condition on a key's absence | ✅ | [kv.go L123](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L123) | `Create` fails with `ErrKeyExists` |
| Delete in the batch | ❌ | [kv.go L139](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L139) | `Delete` takes one key |
| Add in the batch | ❌ | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) | the interface holds `Put`, `Create`, `Update`, `Delete`, and `Purge` |
| Conflict check of reads | ❌ | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) | the interface holds single-key calls |
| Delete of a prefix | ❌ | [kv.go L139](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L139) | `Delete` and `Purge` take one key |
| Put with a time to live | ✅ | [kv.go L1063](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L1063) | `Create` with a TTL option |
| Expiry instant in the reply | ❌ | [kv.go L1063](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L1063) | `Create` returns a revision |
| Credentials limited to a prefix | ✅ | [authorization L3](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/running-a-nats-service/configuration/securing_nats/authorization.md?plain=1#L3) and [ADR-8 L311](https://github.com/nats-io/nats-architecture-and-design/blob/f1d30a50839016f75dab0522db20f7723e7e1287/adr/ADR-8.md?plain=1#L311) | "subject-level permissions on a per-user basis", and a key sent to `$KV.<bucket>.<key>` |
| Replication | ✅ | [JetStream concepts L5](https://github.com/nats-io/nats.docs/blob/f115becf6563e3bbe16bb94cbf87bfceb84199c1/nats-concepts/jetstream/README.md?plain=1#L5) | "you can enable data replication" |

## TiKV

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-key get | ✅ | [kvrpcpb.proto L602](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L602) | `RawBatchGetRequest` with `repeated bytes keys` |
| Version with a read | ✅ | [kvrpcpb.proto L26](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L26) and [kvrpcpb.proto L47](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L47) | `need_commit_ts` and `commit_ts` |
| Get that skips an unchanged value | ❌ | [kvrpcpb.proto L26](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L26) | `GetRequest` has `version`, the snapshot timestamp, and `need_commit_ts` |
| Prefix scan | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `RawScanRequest` with `start_key` and `end_key` |
| Scan without values | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `key_only` |
| Scan limit | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `limit` |
| Reverse scan | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `reverse` |
| Scan from a given key | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `start_key` |
| More-keys flag | ❌ | [kvrpcpb.proto L681](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L681) | `RawScanResponse` holds `kvs` alone |
| Count under a prefix | ✅ | [kvrpcpb.proto L1544](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1544) | `RawChecksumResponse.total_kvs` |
| Count grouped by a delimiter | ❌ | [kvrpcpb.proto L1544](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1544) | `RawChecksumResponse` returns one count for the ranges |
| Count grouped by a length | ❌ | [kvrpcpb.proto L1544](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1544) | `RawChecksumResponse` returns one count for the ranges |
| Multi-key writes apply together | ✅ | [kvrpcpb.proto L105](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L105) | `PrewriteRequest` with `repeated Mutation mutations` |
| Condition on a key's version | ❌ | [kvrpcpb.proto L1353](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1353) | `Mutation` holds `op`, `key`, `value`, and `assertion` |
| Condition on a key's absence | ✅ | [kvrpcpb.proto L1338](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1338) | `Assertion` with `NotExist` |
| Delete in the batch | ✅ | [kvrpcpb.proto L1322](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1322) | `Op` with `Del` |
| Add in the batch | ❌ | [kvrpcpb.proto L1322](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1322) | `Op` holds put, delete, lock, rollback, insert, and check-not-exists |
| Conflict check of reads | ✅ | [README L22](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L22) | "The transaction model is similar to Google's Percolator" |
| Delete of a prefix | ✅ | [kvrpcpb.proto L686](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L686) | `RawDeleteRangeRequest` |
| Put with a time to live | ✅ | [kvrpcpb.proto L613](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L613) | `RawPutRequest.ttl` |
| Expiry instant in the reply | ❌ | [kvrpcpb.proto L1459](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1459) | `RawGetKeyTTLResponse` returns a remaining `ttl` |
| Credentials limited to a prefix | ❌ | [config-template.toml L1235](https://github.com/tikv/tikv/blob/v8.5.8/etc/config-template.toml#L1235) | the `[security]` section holds `ca-path`, `cert-path`, `key-path`, and `cert-allowed-cn` |
| Replication | ✅ | [README L22](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L22) | "the Raft consensus algorithm" |
