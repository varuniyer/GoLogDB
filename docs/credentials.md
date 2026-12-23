# Credentials

A credential is a name and a password. The server knows one administrative credential, whose name is `admin`, and one credential for each project.

## Projects

A project is a set of keys of its own. A connection that logged in with a project's credential reads and writes that project's keys alone: the server puts the project's prefix before every key of a request and removes it from every key of a reply, so a client names and sees only its own keys. Two projects may hold the same key with different values.

A project's name is 1 to 64 of the characters `a` to `z`, `0` to `9`, `.`, `_`, and `-`, and it is another name than `admin` and `replication`. A range's start and end keys are keys of the project too, and an empty end key ends the range at the project's last key, so a range lists only the project's own keys whatever bytes they hold. In the store, a project's keys start with `p`, the name, and a zero byte, and the project's password hash is the value of the key `c` and the name. The store's compression dictionaries sit under keys that start with a zero byte, which no project's prefix reaches, and only operation 22 of the administrative credential stores one (see [Dictionaries](format.md#dictionaries)).

## The Administrative Credential

The administrative credential sets, deletes, and lists the projects' credentials, deletes a project's keys, and sets the compression dictionary while the server runs (see [Protocol](protocol.md)), and those five requests are all that it may send, so every project's keys stay out of its reach. Its password hash comes from a file that `-admin-password-hash` names, which holds the line that `gologdb hash` printed:

```
gologdb hash > admin-password-hash
```

`gologdb hash` prompts on standard error, turns the terminal's echo off, reads the password from standard input up to the end of the first line, and gives the terminal its settings back, also when a signal ends it. At Ctrl-Z it gives the settings back before it stops, and when the shell continues it, it turns the echo off and prompts again. It stops with an error when standard input is another type of file than a terminal, so the password stays out of every command line, file, and pipe. The server admits the administrative credential only from the networks that `-admin-networks` lists, which are the loopback networks by default (see [Inherited Sockets](server.md#inherited-sockets)). From another address, the name `admin` fails as an unknown name does.

## The Replication Credential

The credential named `replication` may send the stream requests alone, operations 20 and 21 (see [Replication](replication.md)). Its password hash comes from the file that `-replication-password-hash` names, and the server admits it only from the networks that `-replication-networks` lists. The name fails from another address as the administrative name does.

## Changes While the Server Runs

- Setting a credential for a new name creates the project's credential. A client can log in with it at once.
- Setting a credential for a name that has one replaces the password. The server ends the connections that logged in with the earlier password, and the project keeps its keys.
- Deleting a credential ends the project's connections and keeps the project's keys. A credential that is set for the same name later reaches those keys again.
- Deleting a project's keys is a request of its own, which the server accepts only for a name without a credential. It deletes the keys in commits of at most 4,096 keys, so a server that stops in the middle leaves the remaining keys for a second request.

A write that waits for its commit when its credential is replaced or deleted gets the reply Forbidden and changes nothing.

## Password Hashes

A password hash is the text `pbkdf2-sha256$600000$<salt>$<key>`: PBKDF2 with HMAC-SHA-256, the iteration count, a salt of 16 random bytes, and the derived key of 32 bytes, both in base64 without padding. The server hashes a project's password when the administrative credential sets it, and the store holds the hash alone.

The first login of a credential derives the key, and the server then remembers an authentication code of that password under a key that it made at its start, so each later login with the same password costs one HMAC. A wrong password costs one key derivation, and so does a login with a name that the server lacks, which the server checks against a hash of random bytes. The server compares keys and authentication codes in constant time. At most four key derivations run at once, and further logins wait for them.
