# Comparison

This page holds the definitions, the sources, and the deployment facts behind the README's comparison table (see [README](../README.md)). Every source below was read on 2026-12-21 UTC.

## Versions

| Store | Version | What was read |
| --- | --- | --- |
| GoLogDB | this repository's `main` | the pages of docs/ named in the GoLogDB table |
| etcd | v3.7.5 | `rpc.proto`, `kv.proto`, and `auth.proto` at that tag, `client/v3/concurrency/stm.go` at that tag, and the quickstart, hardware, and API pages of the v3.7 documentation at commit `d9d123f` of etcd-io/website |
| FoundationDB | 8.0.1 | the documentation's source at that tag, which GitHub marks a prerelease |
| TiKV | v8.5.8 | `etc/config-template.toml` and `README.md` at that tag, kvproto at commit `07aa8c6`, the revision that `Cargo.lock` of that tag names, and the pages of tikv/website at commit `1578bc3` |
| Amazon DynamoDB | API version 2012-08-10 | the API reference and developer guide at docs.aws.amazon.com |
| Valkey | 9.2.2 | `src/commands/*.json` at the tag `9.2.2` of valkey-io/valkey, which GitHub marks the latest release, `README.md` at that tag, and the documentation of valkey-io/valkey-doc at commit `e7ffe74` |

## Rows

A row is one fact. A cell is ✅ only when a primary source documents the fact as a feature of the store's API, which means a field, a call, an option, or a transaction idiom that the documentation names for that purpose. A cell is ❌ when the store's whole documented API offers no such feature. Every Valkey cell reads "key" as a key of Valkey's keyspace, so the members of a sorted set and the paths of a path hash are entries of their own kinds. Every cell counts each store's core server, and Valkey documents search as the separate module valkey-search, with commands such as `FT.CREATE` and `FT.SEARCH` in valkey-doc. The store's own client package is the one that the store's repository publishes at the same tag, and a condition that the caller assembles by hand from values it carries counts as the caller's own assertion, not as a read that the store recorded. A row that this rule leaves open for any of the stores in the table is left out of the table.

### Reads

- Version with a read means that a read of a key returns the key's version.
- Read of several keys means that one request reads several keys that the caller names, and the reply shows which of them lack a value.
- Unchanged value left out means that a read names the version of the key that the client holds, and the reply omits the value while the key has that version.

### Scans

- Range scan means that a scan takes the first and the last key of a range.
- Scan without values means that a scan returns keys alone.
- Scan limit means that a scan takes the most entries to return.
- Reverse scan means that a scan returns the keys from the last to the first.
- Scan from a named key means that a scan starts at a key that the caller names.
- More-keys flag means that the reply of a scan says whether more keys follow.

### Counts

- Count of keys means that a request returns the number of keys in a prefix or range.
- Count grouped by a delimiter means that a request returns a count for each group of keys that share the text up to a delimiter.
- Count grouped by a length means that a request returns a count for each group of keys that share their first bytes up to a length.

### Writes

- Multi-key writes apply together means that one request writes several keys, and either all of its writes apply or none.
- Condition on a key's version means that a write names a key's version and fails when the key has another.
- Condition on a key's value means that a write names a value and applies only while the key holds that value. A write is a put, a delete, or a transaction, so a store that offers the condition for a delete alone or for a compare-and-swap in its raw API counts, and its Words column names the limit.
- Condition on a range means that a write names a range of keys and a version or revision, and fails when a key in the range changed after it.
- Delete in the batch means that a delete is one of the writes that apply together.
- Add in the batch means that an addition to a counter is one of the writes that apply together.
- Conflict check of reads means that a call of the store's API or of the store's own client package records what a transaction reads, and the store refuses the commit when a recorded key changed after it was read.
- Delete of a range means that one request deletes the keys of a range or prefix that the caller names.
- Write returns the previous value means that a write returns the value that it replaced, in its own reply. A store whose compare-and-swap alone returns it counts, and its Words column names the limit.

### Leases

- Put with a time to live means that one write sets the key's time to live.
- Expiry instant in the reply means that the reply gives the instant at which the lease expires.

### Servers

- A copy that follows writes means that the server copies its data to other servers, whether or not a write waits for the copy. A copy that a write leaves unawaited may lag the primary by the commits it has yet to receive.
- A write waits for the copy means that a documented setting or call holds a write's reply until other servers hold the write. The cell names the writes that the setting covers, and it states a failover's effect on them only when the source does.
- Credential limited to its own keys means that the server limits a credential to a set of keys and refuses it every other key.
- Data larger than memory means that a documented way of running the server lets its keys and values exceed the memory of the servers.

## Deployment

The README leaves out facts that are values and not properties.

| Store | Language | How the documented server runs | Source |
| --- | --- | --- | --- |
| GoLogDB | Go | one program, `gologdb` | [Server](server.md) |
| etcd | Go | one program, `etcd`, as "a single-member cluster" | [quickstart L7](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/quickstart.md?plain=1#L7) |
| FoundationDB | C++ | `fdbserver` "run and monitored" by the `fdbmonitor` daemon | [configuration.rst L183](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L183) |
| TiKV | Rust | "run separately with PD, which is the minimal deployment required" | [README L83](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L83) |
| Valkey | C | one program, `valkey-server`, started as `./valkey-server` | [README L176](https://github.com/valkey-io/valkey/blob/9.2.2/README.md?plain=1#L176) |

Amazon DynamoDB is a managed service that AWS runs and exposes as an API, so the table lists only the servers that a deployment runs itself. Valkey is an in-memory data structure store (README L6 at the tag).

The languages are the primary languages that GitHub reports for each repository.

## GoLogDB

| Row | Cell | Source |
| --- | --- | --- |
| Version with a read | ✅ | [Protocol](protocol.md), Get, Operation 1, the version in the reply |
| Read of several keys | ✅ | [Protocol](protocol.md), Multi-Get, Operation 2, one answer for each key |
| Unchanged value left out | ✅ | [Protocol](protocol.md), Get, Operation 1, the version whose value the client holds |
| Range scan | ✅ | [Protocol](protocol.md), Range Scan, Operation 9, the start and end keys |
| Scan without values | ✅ | [Protocol](protocol.md), Scan, flag 1 |
| Scan limit | ✅ | [Protocol](protocol.md), Scan, the limit field |
| Reverse scan | ✅ | [Protocol](protocol.md), Scan, flag 2 |
| Scan from a named key | ✅ | [Protocol](protocol.md), Scan, flag 4 and the cursor |
| More-keys flag | ✅ | [Protocol](protocol.md), Scan, the reply's first byte |
| Count of keys | ✅ | [Protocol](protocol.md), Count, grouping 0 |
| Count grouped by a delimiter | ✅ | [Protocol](protocol.md), Count, grouping 1 |
| Count grouped by a length | ✅ | [Protocol](protocol.md), Count, grouping 2 |
| Multi-key writes apply together | ✅ | [Protocol](protocol.md), Transaction, Operation 7, "as one write" |
| Condition on a key's version | ✅ | [Protocol](protocol.md), Transaction, Operation 7, a condition for a version |
| Condition on a key's value | ✅ | [Protocol](protocol.md), Transaction, Operation 7, a condition for a value |
| Condition on a range | ✅ | [Protocol](protocol.md), Transaction, Operation 7, a condition for a range, and [Sequence](protocol.md#sequence-operation-11) for the number that it names |
| Delete in the batch | ✅ | [Protocol](protocol.md), Transaction, Operation 7, effect type 1 |
| Add in the batch | ✅ | [Protocol](protocol.md), Transaction, Operation 7, effect type 2 |
| Conflict check of reads | ✅ | [Python Client](python-client.md), Read Set, where the exit sends one transaction request that applies the writes only while every recorded read still holds, for keys and ranges |
| Delete of a range | ✅ | [Protocol](protocol.md), Range Delete, Operation 10, the start and end keys, and one request deletes at most the cap of [Limits](limits.md) |
| Write returns the previous value | ✅ | [Protocol](protocol.md), Put Returning Previous, Operation 12, and Delete Returning Previous, Operation 13, the previous value in the OK reply |
| Put with a time to live | ✅ | [Protocol](protocol.md), Lease, Operation 8, the duration |
| Expiry instant in the reply | ✅ | [Protocol](protocol.md), Lease, Operation 8, the OK reply |
| A copy that follows writes | ✅ | [Replication](replication.md), a replica copies the primary's log and may lag it |
| A write waits for the copy | ✅ | [Replication](replication.md#synchronous-mode), `-synchronous-replicas`, which holds each write's reply until that many replicas hold the write |
| Credential limited to its own keys | ✅ | [Credentials](credentials.md#projects), a project's credential reads and writes that project's keys alone |
| Data larger than memory | ✅ | [Limits](limits.md#store), memory that stays bounded regardless of the number of keys, apart from the free list |

## etcd

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Version with a read | ✅ | [kv.proto L13](https://github.com/etcd-io/etcd/blob/v3.7.5/api/mvccpb/kv.proto#L13) | `version` and `mod_revision` in `KeyValue` |
| Read of several keys | ✅ | [rpc.proto L70](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L70) and [config.go L64](https://github.com/etcd-io/etcd/blob/v3.7.5/server/embed/config.go#L64) | `Txn` with a `request_range` for each key, at most 128 operations by default |
| Unchanged value left out | ❌ | [rpc.proto L488](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L488) | `min_mod_revision` is documented as a filter of keys alone |
| Range scan | ✅ | [rpc.proto L450](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L450) | `key` and `range_end` |
| Scan without values | ✅ | [rpc.proto L482](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L482) | `keys_only` |
| Scan limit | ✅ | [rpc.proto L462](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L462) | `limit` |
| Reverse scan | ✅ | [rpc.proto L437](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L437) | `sort_order` with `DESCEND` |
| Scan from a named key | ✅ | [rpc.proto L450](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L450) | `key` as the range's first key |
| More-keys flag | ✅ | [rpc.proto L512](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L512) | `more` |
| Count of keys | ✅ | [rpc.proto L485](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L485) | "returns only the count of the keys in the range" |
| Count grouped by a delimiter | ❌ | [rpc.proto L485](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L485) | `RangeRequest` with `count_only` returns one count for the range |
| Count grouped by a length | ❌ | [rpc.proto L485](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L485) | `count_only` returns one count for the range |
| Multi-key writes apply together | ✅ | [api.md L267](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/learning/api.md?plain=1#L267) | "A transaction can atomically process multiple requests in a single request." |
| Condition on a key's version | ✅ | [rpc.proto L602](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L602) | `Compare` on `VERSION` |
| Condition on a key's value | ✅ | [rpc.proto L619](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L619) and [L636](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L636) | `Compare` with the target `VALUE` and `bytes value` |
| Condition on a range | ✅ | [rpc.proto L642](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L642) | "range_end compares the given target to all keys in the range [key, range_end)", with the target `MOD` |
| Delete in the batch | ✅ | [rpc.proto L579](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L579) | `request_delete_range` |
| Add in the batch | ❌ | [rpc.proto L579](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L579) | `RequestOp` holds range, put, delete range, and txn requests |
| Conflict check of reads | ✅ | [stm.go L26](https://github.com/etcd-io/etcd/blob/v3.7.5/client/v3/concurrency/stm.go#L26) and [api.md L93](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/learning/api.md?plain=1#L93) | `concurrency.NewSTM` with "inserts the key in the txn's read set", and "the modification revision is used for detecting software transactional memory read set conflicts" |
| Delete of a range | ✅ | [rpc.proto L552](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L552) | `DeleteRangeRequest` with `range_end` |
| Write returns the previous value | ✅ | [rpc.proto L531](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L531) and [L564](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L564) | `PutRequest.prev_kv` and `DeleteRangeRequest.prev_kv`, "The previous key-value pair will be returned in the put response." |
| Put with a time to live | ❌ | [rpc.proto L527](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L527) | `PutRequest.lease` names a lease ID that an earlier call grants |
| Expiry instant in the reply | ❌ | [rpc.proto L869](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L869) | `LeaseGrantRequest` returns a TTL in seconds |
| A copy that follows writes | ✅ | [hardware page](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/op-guide/hardware.md?plain=1#L24) | "a majority of etcd cluster members must write every request" |
| A write waits for the copy | ✅ | [faq.md L85](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/faq.md?plain=1#L85) and [api_guarantees.md L131](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/learning/api_guarantees.md?plain=1#L131) | "(n/2)+1 members, a majority, must agree on a proposal before it can be committed to the cluster", and an operation "is considered complete when it is committed through consensus" |
| Credential limited to its own keys | ✅ | [rbac.md L98](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/op-guide/authentication/rbac.md?plain=1#L98) and [security.md L7](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/op-guide/security.md?plain=1#L7) | "Roles are granted access to a single key or a range of keys", once authentication is enabled, which is off by default |
| Data larger than memory | ❌ | [faq.md L11](https://github.com/etcd-io/website/blob/d9d123fa7a4fb356e453f317f498d17bf22634f5/content/en/docs/v3.7/faq.md?plain=1#L11) | "designed to hold small amounts of data that can fit entirely in memory" |

## FoundationDB

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Version with a read | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` returns the value alone |
| Read of several keys | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` takes one key |
| Unchanged value left out | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` takes a key alone |
| Range scan | ✅ | [api-python.rst L835](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L835) | `get_range(begin, end)` |
| Scan without values | ❌ | [api-c.rst L859](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-c.rst#L859) | `fdb_transaction_get_range` returns keys with their values |
| Scan limit | ✅ | [api-python.rst L855](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L855) | `limit` |
| Reverse scan | ✅ | [api-python.rst L855](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L855) | `reverse` |
| Scan from a named key | ✅ | [api-python.rst L287](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L287) | `KeySelector.first_greater_than` |
| More-keys flag | ✅ | [api-c.rst L373](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-c.rst#L373) | `out_more` |
| Count of keys | ❌ | [api-python.rst L1133](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L1133) | `get_estimated_range_size_bytes` returns bytes |
| Count grouped by a delimiter | ❌ | [api-python.rst L835](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L835) | `get_range` returns pairs |
| Count grouped by a length | ❌ | [api-python.rst L835](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L835) | `get_range` returns pairs |
| Multi-key writes apply together | ✅ | [developer-guide.rst L362](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/developer-guide.rst#L362) | "Either all of the writes in the transaction happen, or none of them happen." |
| Condition on a key's version | ❌ | [api-python.rst L820](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L820) | `Transaction.get` returns the value alone |
| Condition on a key's value | ✅ | [api-python.rst L986](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L986) and [api-common.rst.inc L115](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-common.rst.inc#L115) | `Transaction.compare_and_clear`, for a clear alone: "If the existing value in the database is equal to the given value, then given key is cleared." |
| Condition on a range | ✅ | [api-common.rst.inc L213](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-common.rst.inc#L213) and [api-python.rst L1114](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L1114) | "Adds a range of keys to the transaction's read conflict ranges as if you had read the range", and `Transaction.set_read_version` |
| Delete in the batch | ✅ | [api-python.rst L922](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L922) | `Transaction.clear` |
| Add in the batch | ✅ | [api-python.rst L968](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L968) | `Transaction.add` |
| Conflict check of reads | ✅ | [developer-guide.rst L373](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/developer-guide.rst#L373) | "no value read by a transaction has been modified by another transaction since the read occurred" |
| Delete of a range | ✅ | [api-python.rst L940](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L940) | `clear_range_startswith` |
| Write returns the previous value | ❌ | [api-python.rst L915](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L915) and [L922](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L922) | `Transaction.set` and `Transaction.clear` return immediately with no value |
| Put with a time to live | ❌ | [api-python.rst L915](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L915) | `Transaction.set` takes a key and a value |
| Expiry instant in the reply | ❌ | [api-python.rst L915](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L915) | `Transaction.set` takes a key and a value |
| A copy that follows writes | ✅ | [configuration.rst L416](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L416) | "FoundationDB replicates data to three machines" |
| A write waits for the copy | ✅ | [configuration.rst L461](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L461) | "FoundationDB commits transactions to disk with the number of copies indicated by the redundancy mode before reporting them committed." |
| Credential limited to its own keys | ❌ | [known-limitations.rst L74](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/known-limitations.rst#L74) | "Anyone who can connect to a FoundationDB cluster can read and write every key in the database." |
| Data larger than memory | ✅ | [configuration.rst L39](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L39) | "SSDs are required when storing data sets larger than memory", with an `ssd` storage engine, while the packaged single-server install uses the `memory` engine |

## TiKV

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Version with a read | ✅ | [kvrpcpb.proto L26](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L26) and [kvrpcpb.proto L47](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L47) | `need_commit_ts` and `commit_ts` |
| Read of several keys | ✅ | [kvrpcpb.proto L602](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L602) and [mod.rs L2295](https://github.com/tikv/tikv/blob/v8.5.8/src/storage/mod.rs#L2295) | `RawBatchGet` and `KvBatchGet` take the keys of one Region, and the reply omits a missing key |
| Unchanged value left out | ❌ | [kvrpcpb.proto L26](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L26) and [kvrpcpb.proto L589](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L589) | `GetRequest` and `RawGetRequest` name a key to read, and the version in `GetRequest` is the timestamp of the snapshot |
| Range scan | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `start_key` and `end_key` |
| Scan without values | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `key_only` |
| Scan limit | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `limit` |
| Reverse scan | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `reverse` |
| Scan from a named key | ✅ | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `start_key` |
| More-keys flag | ❌ | [kvrpcpb.proto L681](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L681) | `RawScanResponse` holds `kvs` alone |
| Count of keys | ✅ | [checksum page L15](https://github.com/tikv/website/blob/1578bc39bd256d4e894ce341a108be1647b9e14d/content/docs/dev/develop/rawkv/checksum.md?plain=1#L15) and [kvrpcpb.proto L1544](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1544) | "TotalKVs: The number of key-value pairs", and `RawChecksumResponse.total_kvs` |
| Count grouped by a delimiter | ❌ | [kvrpcpb.proto L1544](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1544) | `RawChecksumResponse` returns one count for the ranges |
| Count grouped by a length | ❌ | [kvrpcpb.proto L1544](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1544) | `RawChecksumResponse` returns one count for the ranges |
| Multi-key writes apply together | ✅ | [transactions page L84](https://github.com/tikv/website/blob/1578bc39bd256d4e894ce341a108be1647b9e14d/content/docs/dev/concepts/explore-tikv-features/distributed-transaction.md?plain=1#L84) and [kvrpcpb.proto L105](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L105) | "TiKV supports distributed transactions", and `PrewriteRequest` with `repeated Mutation mutations` |
| Condition on a key's version | ❌ | [kvrpcpb.proto L1353](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1353) | `Mutation` holds `op`, `key`, `value`, and `assertion` |
| Condition on a key's value | ✅ | [kvrpcpb.proto L1472](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1472) and [L1477](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1477) | The raw API's `RawCASRequest` with `previous_value` and `previous_not_exist` |
| Condition on a range | ❌ | [kvrpcpb.proto L1353](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1353) | `Mutation` holds one `key`, and `PrewriteRequest` holds a list of mutations and one `start_version` |
| Delete in the batch | ✅ | [kvrpcpb.proto L1322](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1322) | `Op` with `Del` |
| Add in the batch | ❌ | [kvrpcpb.proto L1322](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1322) | `Op` holds put, delete, lock, rollback, insert, and check-not-exists |
| Conflict check of reads | ❌ | [transactions page L28](https://github.com/tikv/website/blob/1578bc39bd256d4e894ce341a108be1647b9e14d/content/docs/dev/concepts/explore-tikv-features/distributed-transaction.md?plain=1#L28), [L86](https://github.com/tikv/website/blob/1578bc39bd256d4e894ce341a108be1647b9e14d/content/docs/dev/concepts/explore-tikv-features/distributed-transaction.md?plain=1#L86), and [kvrpcpb.proto](https://github.com/pingcap/kvproto/blob/07aa8c6/proto/kvrpcpb.proto#L1051) | "conflicting changes are detected as part of a transaction commit", and the `WriteConflict` error, so the documented check covers the updates that the transaction made |
| Delete of a range | ✅ | [kvrpcpb.proto L686](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L686) | `RawDeleteRangeRequest` |
| Write returns the previous value | ✅ | [kvrpcpb.proto L1482](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1482) and [L1486](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1486) | The raw API's compare-and-swap alone: `RawCASResponse.previous_value`, "The previous value regardless of whether the comparison is succeed." `RawPutResponse` (L622) and `RawDeleteResponse` (L652) hold an error alone |
| Put with a time to live | ✅ | [TTL page L10](https://github.com/tikv/website/blob/1578bc39bd256d4e894ce341a108be1647b9e14d/content/docs/dev/concepts/explore-tikv-features/ttl.md?plain=1#L10) and [kvrpcpb.proto L613](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L613) | "TTL is a data clearing mechanism", and `RawPutRequest.ttl` |
| Expiry instant in the reply | ❌ | [kvrpcpb.proto L1459](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1459) | `RawGetKeyTTLResponse` returns a remaining `ttl` |
| A copy that follows writes | ✅ | [README L22](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L22) | "the Raft consensus algorithm" |
| A write waits for the copy | ✅ | [raft page L16](https://github.com/tikv/website/blob/1578bc39bd256d4e894ce341a108be1647b9e14d/content/deep-dive/consensus-algorithm/raft.md?plain=1#L16) | "All requests are then replicated to a quorum before being acted on, then confirmed with the requester." |
| Credential limited to its own keys | ❌ | [security.md L95](https://github.com/tikv/website/blob/1578bc39bd256d4e894ce341a108be1647b9e14d/content/docs/dev/deploy/configure/security.md?plain=1#L95) | A client is limited by the common name of its certificate alone, which admits it to every key |
| Data larger than memory | ✅ | [README L32](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L32) | "TiKV excels in horizontal scalability and can easily scale to 100+ TBs of data" |

## Amazon DynamoDB

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Version with a read | ❌ | [GetItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_GetItem.html#DDB-GetItem-response-Item) | `GetItem` returns the item's attributes, and the application keeps any version in an attribute |
| Read of several keys | ✅ | [TransactGetItems](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactGetItems.html#DDB-TransactGetItems-response-Responses) | `TransactGetItems` reads at most 100 items, and the response for a missing item is null |
| Unchanged value left out | ❌ | [GetItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_GetItem.html#API_GetItem_RequestSyntax) | `GetItem` takes the key, the attributes to return, and the consistency of the read |
| Range scan | ✅ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-KeyConditionExpression) | `BETWEEN :sortkeyval1 AND :sortkeyval2` on the sort key |
| Scan without values | ✅ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-ProjectionExpression) | `ProjectionExpression` naming the key attributes |
| Scan limit | ❌ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-Limit) | `Limit` is "the maximum number of items to evaluate (not necessarily the number of matching items)" |
| Reverse scan | ✅ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-ScanIndexForward) | `ScanIndexForward` set to false |
| Scan from a named key | ✅ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-ExclusiveStartKey) | `ExclusiveStartKey`, "the primary key of the first item that this operation will evaluate" |
| More-keys flag | ❌ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-response-LastEvaluatedKey) | "If LastEvaluatedKey is not empty, it does not necessarily mean that there is more data in the result set." |
| Count of keys | ✅ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-Select) | `Select` with `COUNT`, "the number of matching items" |
| Count grouped by a delimiter | ❌ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-Select) | `COUNT` returns one count for the query |
| Count grouped by a length | ❌ | [Query](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html#DDB-Query-request-Select) | `COUNT` returns one count for the query |
| Multi-key writes apply together | ✅ | [TransactWriteItems](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html) | "The actions are completed atomically so that either all of them succeed, or all of them fail." |
| Condition on a key's version | ❌ | [UpdateItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html#DDB-UpdateItem-request-ConditionExpression) | `ConditionExpression` tests attributes, and the API stores each item's attributes alone |
| Condition on a key's value | ✅ | [PutItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutItem.html#DDB-PutItem-request-ConditionExpression), [DeleteItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_DeleteItem.html#DDB-DeleteItem-request-ConditionExpression), and [UpdateItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html#DDB-UpdateItem-request-ConditionExpression) | `ConditionExpression`, "A condition that must be satisfied in order for a conditional PutItem operation to succeed." It compares the attributes of an item, which hold its value |
| Condition on a range | ❌ | [ConditionCheck](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_ConditionCheck.html#DDB-Type-ConditionCheck-Key) | `ConditionCheck` holds one item's primary key |
| Delete in the batch | ✅ | [TransactWriteItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItem.html) | `Delete` |
| Add in the batch | ✅ | [UpdateItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html#DDB-UpdateItem-request-UpdateExpression) | `Update` with the `ADD` action, which adds a number to the attribute |
| Conflict check of reads | ❌ | [TransactWriteItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItem.html) | `ConditionCheck` and each `ConditionExpression` test the current attributes of an item that the caller lists, and a read is a separate `TransactGetItems` call. The [optimistic locking page](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBMapper.OptimisticLocking.html) states that "the application records the version number of that item" |
| Delete of a range | ❌ | [DeleteItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_DeleteItem.html#DDB-DeleteItem-request-Key) | `DeleteItem` takes "all of the key attributes" of one item |
| Write returns the previous value | ✅ | [PutItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutItem.html#DDB-PutItem-request-ReturnValues), [DeleteItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_DeleteItem.html#DDB-DeleteItem-request-ReturnValues), and [UpdateItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html#DDB-UpdateItem-request-ReturnValues) | `ReturnValues` with `ALL_OLD`: "If PutItem overwrote an attribute name-value pair, then the content of the old item is returned." |
| Put with a time to live | ✅ | [TTL page](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html) | "Each time an item is created or updated, you can compute the expiration time and save it in the TTL attribute." |
| Expiry instant in the reply | ❌ | [PutItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutItem.html#DDB-PutItem-request-ReturnValues) | `ReturnValues` returns the old attributes alone |
| A copy that follows writes | ✅ | [Introduction](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Introduction.html) | "DynamoDB automatically replicates your data across three Availability Zones" |
| A write waits for the copy | ✅ | [Read consistency page](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html) | "With multi-Region strong consistency (MRSC), item changes are synchronously replicated to another Region before the write returns", which covers a global table that uses that mode |
| Credential limited to its own keys | ✅ | [Conditions page](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html) | `dynamodb:LeadingKeys` in an IAM policy, which limits partition key values alone |
| Data larger than memory | ✅ | [Partitions page](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.Partitions.html) | A partition is storage "backed by solid state drives (SSDs)" |

## Valkey

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Version with a read | ❌ | [get.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/get.json#L3) | `GET` returns the string value alone |
| Read of several keys | ✅ | [mget.md L2](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/commands/mget.md?plain=1#L2) and [cluster-spec.md L23](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/cluster-spec.md?plain=1#L23) | `MGET` returns `nil` for a missing key, and in a cluster its keys hash to one slot |
| Unchanged value left out | ❌ | [get.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/get.json#L3) | `GET` takes the key alone |
| Range scan | ❌ | [scan.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/scan.json#L3) | `SCAN` takes a cursor, a pattern, a count, and a type, and iterates the key names |
| Scan without values | ✅ | [scan.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/scan.json#L3) | "Iterates over the key names in the database." |
| Scan limit | ❌ | [scan.md L86](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/commands/scan.md?plain=1#L86) | `COUNT` "is just a hint for the implementation" |
| Reverse scan | ❌ | [scan.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/scan.json#L3) | `SCAN` has no option for the direction |
| Scan from a named key | ❌ | [scan.md L16](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/commands/scan.md?plain=1#L16) | the cursor is a number that a previous reply returns |
| More-keys flag | ❌ | [scan.md L78](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/commands/scan.md?plain=1#L78) | the reply holds a cursor and keys, and a call may return zero keys |
| Count of keys | ❌ | [dbsize.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/dbsize.json#L3) | `DBSIZE` returns the number of keys in the whole database |
| Count grouped by a delimiter | ❌ | [dbsize.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/dbsize.json#L3) | `DBSIZE` returns one count |
| Count grouped by a length | ❌ | [dbsize.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/dbsize.json#L3) | `DBSIZE` returns one count |
| Multi-key writes apply together | ✅ | [mset.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/mset.json#L3) | "Atomically creates or modifies the string values of one or more keys." |
| Condition on a key's version | ❌ | [watch.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/watch.json#L3) | `WATCH` names keys alone |
| Condition on a key's value | ✅ | [set.json L118](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/set.json#L118), [delex.json L58](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/delex.json#L58), and [delifeq.json L2](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/delifeq.json#L2) | `SET` with `IFEQ` (since 8.1.0), `DELEX` with `IFEQ` (since 9.2.0), and `DELIFEQ` (since 9.0.0) |
| Condition on a range | ❌ | [watch.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/watch.json#L3) | `WATCH` names keys alone |
| Delete in the batch | ✅ | [transactions.md L11](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/transactions.md?plain=1#L11) | "All the commands in a transaction are serialized and executed sequentially", with `DEL` among them |
| Add in the batch | ✅ | [transactions.md L50](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/transactions.md?plain=1#L50) | "The following example increments keys `foo` and `bar` atomically." |
| Conflict check of reads | ✅ | [transactions.md L202](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/transactions.md?plain=1#L202) | "If at least one watched key is modified before the `EXEC` command, the whole transaction aborts", under the heading "Optimistic locking using check-and-set" |
| Delete of a range | ❌ | [del.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/del.json#L3) | `DEL` takes keys |
| Write returns the previous value | ✅ | [set.json L133](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/set.json#L133), [getdel.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/getdel.json#L3), and [getset.json L3](https://github.com/valkey-io/valkey/blob/9.2.2/src/commands/getset.json#L3) | `SET` with `GET` (since 6.2.0), `GETDEL`, and `GETSET` |
| Put with a time to live | ✅ | [set.md L9](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/commands/set.md?plain=1#L9) | `EX` seconds and `PX` milliseconds |
| Expiry instant in the reply | ❌ | [set.md L22](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/commands/set.md?plain=1#L22) | the reply is `OK`, the old value, or null |
| A copy that follows writes | ✅ | [replication.md L14](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/replication.md?plain=1#L14) | "Valkey uses asynchronous replication" |
| A write waits for the copy | ✅ | [wait.md L1](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/commands/wait.md?plain=1#L1) and [replication.md L21](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/replication.md?plain=1#L21) | `WAIT` "blocks the current client until all the previous write commands are successfully transferred and acknowledged by at least the specified number of replicas". The call covers the writes of its own connection and returns the number of replicas reached, and "acknowledged writes can still be lost during a failover" |
| Credential limited to its own keys | ✅ | [acl.md L95](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/acl.md?plain=1#L95) and [acl.md L86](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/acl.md?plain=1#L86) | `~<pattern>` limits a user to the matching keys, and `-<command>` removes `SCAN` and `KEYS`, which return the names of all keys |
| Data larger than memory | ❌ | [faq.md L33](https://github.com/valkey-io/valkey-doc/blob/e7ffe74fc67ff8c02e3985dcdc984cf44022b209/topics/faq.md?plain=1#L33) | "there are no plans to create an on disk backend for Valkey" |
