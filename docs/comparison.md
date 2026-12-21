# Comparison

This page holds the sources of the README's comparison table (see [README](../README.md)). A cell of the table holds `yes` when the source names the feature, `partial` with the words that say what the source offers instead, and `no` when the source's list of operations lacks the feature. Every source below was read on 2026-12-20.

## Versions

| Store | Version | What was read |
| --- | --- | --- |
| gologdb | this repository's `main` | the pages of docs/ named in the gologdb table |
| etcd | v3.7.5 | `rpc.proto`, `kv.proto`, and `auth.proto` at that tag, `server/embed/config.go`, and the quickstart and hardware pages of the v3.7 and v3.6 documentation |
| FoundationDB | 8.0.1 | the documentation's source at that tag, which GitHub marks a prerelease, and the 7.4.8 pages for tenants |
| NATS JetStream key-value | nats-server v2.15.4 and nats.go v1.56.0 | `jetstream/kv.go` at nats.go v1.56.0, ADR-8 on the `main` branch of nats-architecture-and-design, and the `main` branch of nats.docs |
| TiKV | v8.5.8 | `etc/config-template.toml` and `README.md` at that tag, and kvproto at commit `07aa8c6`, the revision that `Cargo.lock` of that tag names |

## Rows

Each row names what a cell tests.

- Multi-get means one request that names several keys and reads one state of the store.
- Keys-only prefix scan means a read of the keys that start with a prefix that returns no values.
- Scan limit, reverse, resume means a limit on the entries returned, an order from the last key to the first, and a way to continue after the last key returned.
- Count means the number of keys under a prefix, computed by the server. Grouped count means the number of keys for each group that a delimiter or a length defines.
- Get that skips an unchanged value means a read that sends the value only when its version differs from the one the caller holds.
- Atomic batch means several writes that all apply or none apply, conditioned on a key's absence or its version.
- Atomic add means an addition to a stored counter in the same atomic step as other writes.
- Lease means a key that an owner takes or renews in one call, whose expiry the server computes from its own clock and returns.
- Credentials confined to a key prefix means a login whose reads and writes reach one project's keys alone.
- Server in one program means that the documented way to run the server starts one program.
- Language is the primary language of the store's repository on GitHub.
- Replication means that the server copies its data to other servers.

## gologdb

| Row | Cell | Source |
| --- | --- | --- |
| Multi-get | yes | [Protocol](protocol.md), Multi-Get, Operation 2. [Operations](operations.md), Reads, `MultiGet` |
| Keys-only prefix scan | yes | [Protocol](protocol.md), Scan, flag 1 leaves the values out |
| Scan limit, reverse, resume | yes | [Protocol](protocol.md), Scan, flags 2 and 4 and the limit field |
| Count | yes | [Protocol](protocol.md), Count, grouping 0 |
| Grouped count | yes | [Protocol](protocol.md), Count, groupings 1 and 2 |
| Get that skips an unchanged value | yes | [Protocol](protocol.md), Get, the version of the key whose value the client holds |
| Atomic batch | yes | [Protocol](protocol.md), Transaction, Operation 7, conditions for absence and for a version |
| Atomic add | yes | [Protocol](protocol.md), Transaction, effect type 2 |
| Lease | yes | [Protocol](protocol.md), Lease, Operation 8, the expiry from the server's reading of its clock |
| Credentials confined to a key prefix | yes | [Credentials](credentials.md), Projects, the server puts the project's prefix before every key |
| Server in one program | yes | [Server](server.md), the `gologdb` command |
| Language | Go | [README](../README.md), the opening paragraph |
| Replication | no | [Server](server.md), a server serves one store's directory, and [Protocol](protocol.md) lists no replication operation |

## etcd

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-get | partial: Txn of Range requests | [rpc.proto L579](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L579) | `RequestOp` holds `request_range`, and `TxnRequest` takes a list of them |
| Keys-only prefix scan | yes | [rpc.proto L450](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L450) and [L482](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L482) | `range_end` as "all keys prefixed with key", and `keys_only` |
| Scan limit, reverse, resume | yes | [rpc.proto L462](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L462) and [L469](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L469) | `limit`, `sort_order` with `DESCEND`, and the range's first key |
| Count | yes | [rpc.proto L485](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L485) | "returns only the count of the keys in the range" |
| Grouped count | no | [rpc.proto L33](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L33) | the RPC lists of the KV, Watch, Lease, Cluster, Maintenance, and Auth services hold no grouped count |
| Get that skips an unchanged value | partial: built from Txn | [rpc.proto L602](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L602) | `Compare` with `NOT_EQUAL` on `VERSION`, and a `Range` in `success` |
| Atomic batch | yes | [rpc.proto L663](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L663) and [kv.proto L13](https://github.com/etcd-io/etcd/blob/v3.7.5/api/mvccpb/kv.proto#L13) | "A MultiOp is applied atomically", and a deletion "resets the version to zero" |
| Atomic add | no | [rpc.proto L579](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L579) | `RequestOp` holds range, put, delete range, and txn requests |
| Lease | partial: separate lease objects | [rpc.proto L869](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L869) and [L527](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L527) | `LeaseGrantRequest` with a TTL in seconds, and `PutRequest.lease` |
| Credentials confined to a key prefix | yes | [auth.proto L19](https://github.com/etcd-io/etcd/blob/v3.7.5/api/authpb/auth.proto#L19) and [rpc.proto L1312](https://github.com/etcd-io/etcd/blob/v3.7.5/api/etcdserverpb/rpc.proto#L1312) | `Permission` with `key` and `range_end`, and `AuthRoleGrantPermissionRequest` |
| Server in one program | yes | [quickstart](https://github.com/etcd-io/website/blob/main/content/en/docs/v3.7/quickstart.md?plain=1#L7) | "single-member cluster of etcd" started by `$ etcd` |
| Language | Go | [repository](https://github.com/etcd-io/etcd) | GitHub's primary language |
| Replication | yes | [hardware page](https://github.com/etcd-io/website/blob/main/content/en/docs/v3.7/op-guide/hardware.md?plain=1#L24) | "a majority of etcd cluster members must write every request" |

## FoundationDB

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-get | no | [api-python.rst](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst) | the methods of `Database` and `Transaction` hold `get`, `get_key`, and `get_range`, and no call that takes several keys |
| Keys-only prefix scan | no | [api-c.rst L859](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-c.rst#L859) | `fdb_transaction_get_range` takes no keys-only argument |
| Scan limit, reverse, resume | yes | [api-python.rst L855](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L855) and [L287](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L287) | `get_range_startswith` with `limit` and `reverse`, and `KeySelector.first_greater_than` |
| Count | no | [api-python.rst](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst) | no call counts keys. `get_estimated_range_size_bytes` returns bytes |
| Grouped count | no | [api-python.rst](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst) | the same list |
| Get that skips an unchanged value | no | [api-python.rst](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst) | the list holds no per-key version |
| Atomic batch | partial: conflict checks, no versions | [api-python.rst L1093](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L1093) | `add_read_conflict_range`, and the list holds no per-key version |
| Atomic add | yes | [api-python.rst L968](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst#L968) | `Transaction.add` |
| Lease | no | [api-python.rst](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-python.rst) and [api-c.rst](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/api-c.rst) | neither list holds a lease or a time to live |
| Credentials confined to a key prefix | no | [release-notes-800.rst L52](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/release-notes/release-notes-800.rst#L52) | "Removed the experimental multitenancy and metacluster features". The [7.4.8 tenants page](https://apple.github.io/foundationdb/tenants.html) calls tenants experimental |
| Server in one program | partial: fdbmonitor runs fdbserver | [configuration.rst L183](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L183) | "run and monitored on each server by the fdbmonitor daemon" |
| Language | C++ | [repository](https://github.com/apple/foundationdb) | GitHub's primary language |
| Replication | yes | [configuration.rst L416](https://github.com/apple/foundationdb/blob/8.0.1/documentation/sphinx/source/configuration.rst#L416) | "FoundationDB replicates data to three machines" in `triple` mode |

## NATS JetStream key-value

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-get | no | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) and [ADR-8](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-8.md?plain=1#L112) | the `KeyValue` and `KV` interfaces hold `Get` of one key |
| Keys-only prefix scan | partial: subject filters, not byte prefixes | [kv.go L191](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L191) and [key rules](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/key-value-store/README.md?plain=1#L46) | `ListKeysFiltered`, and keys of letters, digits, and a few symbols as "a dot-separated list of tokens" |
| Scan limit, reverse, resume | no | [kv.go L180](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L180) | `Keys` and `ListKeys` take no limit, order, or starting key |
| Count | no | [kv.go L316](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L316) | `Values` counts "how many messages are in the bucket" |
| Grouped count | no | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) | the interface holds no grouped count |
| Get that skips an unchanged value | no | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) | `Get` and `GetRevision` return the value |
| Atomic batch | partial: one key per call | [kv.go L123](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L123) | `Create` fails when the key exists, and `Update` takes the expected revision |
| Atomic add | no | [kv.go L95](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L95) | the interface holds no add |
| Lease | partial: per-key TTL, no owner | [kv.go L1063](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/kv.go#L1063) and [ADR-8 L436](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-8.md?plain=1#L436) | `Create` with a TTL option, and "per-key TTL settings" |
| Credentials confined to a key prefix | partial: subject permissions per user | [authorization.md L3](https://github.com/nats-io/nats.docs/blob/master/running-a-nats-service/configuration/securing_nats/authorization.md?plain=1#L3) and [ADR-8 L311](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-8.md?plain=1#L311) | "subject-level permissions on a per-user basis", and a key sent to `$KV.<bucket>.<key>` |
| Server in one program | yes | [getting started L3](https://github.com/nats-io/nats.docs/blob/master/using-nats/jetstream/getting_started/README.md?plain=1#L3) | "a subsystem built into the NATS server", started with `nats-server -js` |
| Language | Go | [repository](https://github.com/nats-io/nats-server) | GitHub's primary language |
| Replication | yes | [JetStream concepts L5](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/README.md?plain=1#L5) | "you can enable data replication" |

## TiKV

| Row | Cell | Source | Words or API name |
| --- | --- | --- | --- |
| Multi-get | yes | [kvrpcpb.proto L602](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L602) | `RawBatchGetRequest` |
| Keys-only prefix scan | yes | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `RawScanRequest` with `key_only` and `end_key` |
| Scan limit, reverse, resume | yes | [kvrpcpb.proto L669](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L669) | `limit`, `reverse`, and `start_key` |
| Count | partial: inside checksum call | [kvrpcpb.proto L1544](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1544) | `RawChecksumResponse.total_kvs` |
| Grouped count | no | [tikvpb.proto L46](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/tikvpb.proto#L46) | the `Tikv` service's RPC list holds no grouped count. `RawCoprocessor` takes a plugin's name and opaque `data` |
| Get that skips an unchanged value | no | [kvrpcpb.proto L26](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L26) | `GetRequest` and `RawGetRequest` hold no version to compare |
| Atomic batch | partial: absence checks only | [kvrpcpb.proto L1338](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1338) | `Assertion` with `NotExist`, and `Op` with `CheckNotExists` |
| Atomic add | no | [kvrpcpb.proto L1322](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1322) | `Op` holds put, delete, lock, rollback, insert, and check-not-exists values |
| Lease | partial: TTL on puts, no owner | [kvrpcpb.proto L613](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L613) and [L1472](https://github.com/pingcap/kvproto/blob/07aa8c6a46fab0a4cd577119c249c9c8e718c553/proto/kvrpcpb.proto#L1472) | `RawPutRequest.ttl`, and `RawCASRequest` with `previous_value` |
| Credentials confined to a key prefix | no | [config-template.toml L1235](https://github.com/tikv/tikv/blob/v8.5.8/etc/config-template.toml#L1235) | the `[security]` section holds `ca-path`, `cert-path`, `key-path`, and `cert-allowed-cn` |
| Server in one program | no | [README L83](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L83) | "run separately with PD, which is the minimal deployment required" |
| Language | Rust | [repository](https://github.com/tikv/tikv) | GitHub's primary language |
| Replication | yes | [README L22](https://github.com/tikv/tikv/blob/v8.5.8/README.md?plain=1#L22) | "the Raft consensus algorithm" |
