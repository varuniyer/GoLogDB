// Package caps holds the caps of docs/limits.md on the conditions of each type in one transaction. The server
// refuses a transaction past one, and the Go client's read set stops before it sends one.
package caps

const (
	RangeConditions = 16
	KeyConditions   = 10_000
)
