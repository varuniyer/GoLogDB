# gologdb

gologdb is a key-value store for one user, written in Go. It keeps its keys and values in an append-only log, and its code imports Go's standard library alone. The repository holds the store as a Go package today, and the server that puts the store on a network is unwritten.
