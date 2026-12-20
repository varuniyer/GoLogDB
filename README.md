# gologdb

gologdb is a key-value store for one user, written in Go. It keeps its keys and values in an append-only log, and its code imports Go's standard library alone. A server puts the store on a network for several projects, each with a credential and keys of its own, and a Python client speaks to it.

## Quickstart

You need Go, Python, and a checkout of this repository. The steps run the server on a loopback address over plain TCP (see [Server](docs/server.md) for TLS).

1. Build the server and hash an administrative password, which `gologdb hash` reads from your terminal with the echo off (see [Credentials](docs/credentials.md)):
   ```
   go build
   ./gologdb hash > admin-password-hash
   ```
2. Start the server on a new directory. Its first log line names `127.0.0.1:7001`:
   ```
   mkdir data
   ./gologdb -data data -admin-password-hash admin-password-hash
   ```
3. Install the Python client from the checkout. `pip install "git+https://github.com/varuniyer/gologdb@<commit>#subdirectory=clients/python"` installs it from a commit without a checkout:
   ```
   pip install ./clients/python
   ```
4. In Python, create a project's credential as `admin`, then write and read a key as the project (see [Protocol](docs/protocol.md) for every operation):
   ```python
   import getpass
   import gologdb

   with gologdb.Client("127.0.0.1", 7001, "admin", getpass.getpass("Administrative password: ")) as admin:
       admin.set_credential("example", getpass.getpass("New password of example: "))

   with gologdb.Client("127.0.0.1", 7001, "example", getpass.getpass("Password of example: ")) as client:
       version = client.put(b"greeting", b"hello")
       print(client.get(b"greeting"), version)
   ```

## Quickstart for the Go Package

1. Run the tests (see [Durability](docs/durability.md) for what they cover):
   ```
   go test ./store
   ```
2. Write a program in the checkout that opens a store, commits a key, and reads it back (see [Operations](docs/operations.md)):
   ```go
   package main

   import (
   	"fmt"
   	"log"

   	"gologdb/store"
   )

   func main() {
   	s, err := store.Open(".")
   	if err != nil {
   		log.Fatal(err)
   	}
   	defer s.Close()
   	if err := s.Update(func(tx *store.Transaction) error {
   		tx.Put([]byte("greeting"), []byte("hello"))
   		return nil
   	}); err != nil {
   		log.Fatal(err)
   	}
   	s.View(func(r store.Reader) error {
   		value, version, _, err := r.Get([]byte("greeting"))
   		fmt.Printf("%s at version %d\n", value, version)
   		return err
   	})
   }
   ```
3. Save it as `example/main.go`, make a directory for the store, and run the program in it. It prints `hello at version 1`, and a second run prints version 2:
   ```
   mkdir data && cd data && go run ../example
   ```

## Documentation

- [Server](docs/server.md) lists the server's flags and states how it commits.
- [Protocol](docs/protocol.md) states every frame that a client and the server exchange.
- [Credentials](docs/credentials.md) states what a project's credential and the administrative credential reach, and how they change while the server runs.
- [Operations](docs/operations.md) lists the reads and writes of the package and states what a version is.
- [Log Format and Replay](docs/format.md) states the bytes of the log and what the store does with a segment when it opens.
- [Durability](docs/durability.md) states the store's durability claim and the tests behind it.
- [Limits](docs/limits.md) states what the store costs in memory, at its start, and at each commit, and the server's limits on connections and frames.
- [System Call Lists](docs/system-calls.md) covers the lists of the system calls that the server reaches and the commands that write them.
- [Layout](docs/layout.md) names the files of the repository.
