# Server

`gologdb` serves one store's directory, which exists before the server starts:

```
gologdb -data-directory /var/lib/gologdb -admin-password-hash admin-password-hash -certificate certificate.pem -key key.pem -listen 192.0.2.1:7001
```

| Flag | Meaning |
| --- | --- |
| `-data-directory` | The directory of the store (see [File Formats and Recovery](format.md)). |
| `-admin-password-hash` | The file that holds the administrative password's hash (see [Credentials](credentials.md)). |
| `-admin-networks` | The networks from which the administrative credential logs in, as prefixes with commas between them. The default is `127.0.0.0/8,::1/128`. |
| `-listen` | The address that the server listens on, or `fd/N` for an inherited socket (see [Inherited Sockets](#inherited-sockets)). The default is `127.0.0.1:7001`. |
| `-certificate` and `-key` | The files that hold the TLS certificate chain and its private key in PEM. |
| `-replica-of`, `-replica-name`, `-replica-password-file`, and `-replica-certificate-authority-file` | The server replicates from the primary at the host and port that `-replica-of` names, which `-replica-password-file` and `-replica-name` log in to, trusting the certificates in `-replica-certificate-authority-file` (see [Replication](replication.md)). |
| `-compress-minimum-bytes` and `-compression-level` | The server compresses each value of at least that many bytes, 256 by default, with deflate at that level, from 1 to 9 and 5 by default (see [Compression](#compression)). |
| `-cache-bytes` | About the most memory in bytes for decoded nodes of the tree, 512 MiB by default (see [Limits](limits.md)). |
| `-request-semaphore-bytes` and `-reply-semaphore-bytes` | The server bounds large requests and scan and multi-get replies with these semaphores, which hold 128 MiB each by default and at least 64 MiB and 8 MiB (see [Limits](limits.md#server)). |
| `-checkpoint-bytes` | The bytes of changes in memory, or of the log's segment, at which a checkpoint is due, 128 MiB by default and at least 1 (see [Checkpoints](format.md#checkpoints)). |
| `-log-retain-bytes` | The log before the checkpoint that stays for replicas to read, in bytes, 1 GiB by default. |
| `-synchronous-replicas` and `-synchronous-timeout` | The primary answers a write after that many replicas hold it, and answers the status Unconfirmed after the timeout, 10 seconds by default. The first needs `-replication-password-hash` (see [Replication](replication.md#synchronous-mode)). |
| `-replica-synchronous` | The replica sends operation 21 in place of operation 20, which tells the primary the sequence number of the log that the replica has synced, so the primary counts the replica for the writes that wait for replicas (see [Replication](replication.md)). It needs `-replica-of`. |
| `-replication-password-hash` and `-replication-networks` | The file that holds the replication credential's password hash, and the networks from which it logs in, as prefixes with commas between them. The default is `127.0.0.0/8,::1/128`. A server admits replicas only when it has the hash (see [Replication](replication.md)). |

With `-certificate` and `-key`, every connection is TLS under Go's default settings for a server, which accept TLS 1.2 and TLS 1.3. The server reads the two files once, at its start.

Without the two flags the server speaks the protocol over plain TCP, and it starts only when `-listen` names a loopback IP address, such as `127.0.0.1:7001` or `[::1]:7001`, or an inherited Unix socket or loopback socket.

## Inherited Sockets

With `-listen fd/N` the server accepts connections on descriptor N, a listening TCP or Unix stream socket that its parent process passes to it. An init that creates a Unix socket and passes it as descriptor 3 starts the server with `-listen fd/3`. The server ends TLS on that socket under `-certificate` and `-key` as it does on an address. The parent owns the socket's path and permissions, and the server leaves the path in place when it exits.

A peer of a Unix socket runs on the server's machine and has no IP address, so `-admin-networks` and `-replication-networks` admit it when they hold `127.0.0.1` or `::1`, as their defaults do. Behind a proxy on the machine that connects to the socket, every client of the proxy therefore logs in from a loopback address, and the proxy's access rules decide which clients reach the administrative and replication credentials.

The server writes its log to standard error. Its first line names the address that it listens on, which shows the port when `-listen` asks for port 0. On SIGTERM or SIGINT the server finishes the commit and the checkpoint in progress, closes the store, and exits.

## Compression

The server compresses each value of at least `-compress-minimum-bytes` bytes with deflate when it commits the value. A read, a scan, and a value condition see the value as the client wrote it. The log holds a compressed value as a compressed put (see [File Formats and Recovery](format.md)), and the tree holds it compressed too, so a backup, a replica, and a checkpoint copy the compressed bytes.

The compression suits values of text and structured data, such as JSON. The administrative credential can set a dictionary of up to 32 KiB with operation 22 (see [Protocol](protocol.md)). Values that resemble the dictionary compress to fewer bytes once it is set, so a deployment benefits by sending samples of its typical values as the dictionary before it writes most of its data. A value condition on a small value keeps its length check, so values under the minimum stay cheap to compare. A store reads compressed puts and raw puts alike.

## Commits

One goroutine commits every write. It takes the first waiting write, collects the writes that arrive within the next 2 ms or until they hold 16 MiB, and commits them together, so they share the two syncs of one commit (see [Limits](limits.md)). The writes of one connection that are whole in the server's read buffer of 64 KiB behind a write enter that write's commit with it, in their order. The server sends a write's reply after the commit's syncs returned.

After each commit the goroutine starts a checkpoint beside later commits when one is due (see [Checkpoints](format.md#checkpoints)).

## Commands

`gologdb backup -data-directory DIRECTORY -to DIRECTORY` writes a backup of a store's directory into an empty directory, and `gologdb verify DIRECTORY` checks a backup (see [Backup](backup.md)). `gologdb hash` prints a password hash (see [Credentials](credentials.md)), and `gologdb promote -data-directory DIRECTORY` makes a stopped replica's directory a primary's (see [Replication](replication.md)).

