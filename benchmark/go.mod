module gologdb/benchmark

go 1.27

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/magiconair/properties v1.8.0
	github.com/pingcap/go-ycsb v1.0.3
	gologdb v0.0.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/mattn/go-runewidth v0.0.9 // indirect
	github.com/olekukonko/tablewriter v0.0.5 // indirect
	github.com/pingcap/errors v0.11.5-0.20211224045212-9687c2b0f87c // indirect
	go.uber.org/atomic v1.9.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace gologdb => ../
