package main

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"
)

// The universe of the read-set tests is the accounts acct/0 to acct/7, which hold decimal balances, and the
// key n, which holds the number of accounts. A transfer keeps the sum of the balances, and an opening or a
// closing of an account keeps the sum and keeps n equal to the number of accounts.
const (
	accountCount   = 8
	universeKeys   = accountCount + 1
	openedAccounts = 6
	initialBalance = 100
)

// accountKey returns the key of an account. The keys of the accounts sort in the order of the accounts.
func accountKey(account int) string {
	if account == accountCount {
		return "n"
	}
	return fmt.Sprint("acct/", account)
}

// An observation is one read of a transaction. A point read holds the key's account, whether it was found, its
// value, and its version. A range read holds the accounts from first to last, exclusive, with the sequence
// number it was read at and either the listing it returned or, for a count, the number it returned.
type observation struct {
	onRange, isCount bool
	account          int
	found            bool
	value            string
	version          uint64
	first, last      int
	since            uint64
	values           [universeKeys]string
	present          [universeKeys]bool
	count            int
}

// condition returns the condition of the read set that this read adds. A range condition with an empty end
// reaches the end of the project's keys, which a read that includes n uses.
func (o observation) condition() condition {
	switch {
	case o.onRange:
		var end []byte
		if o.last < universeKeys {
			end = []byte(accountKey(o.last))
		}
		return condition{key: []byte(accountKey(o.first)), end: end, onRange: true, since: o.since}
	case o.found:
		return condition{key: []byte(accountKey(o.account)), version: o.version}
	}
	return condition{key: []byte(accountKey(o.account)), absent: true}
}

// An accountWrite is one effect of a transaction on an account.
type accountWrite struct {
	account int
	value   string
	deleted bool
}

// A transaction holds what a client did in one transaction: its reads, its writes, and the commit's outcome. sent and
// returned are the times of the commit's request and reply.
type transactionResult struct {
	reads          []observation
	writes         []accountWrite
	applied        bool
	sequence       uint64
	sent, returned int64
}

// A transactionClient runs the transactions of one connection.
type transactionClient struct {
	t       testing.TB
	c       *testClient
	random  *rand.Rand
	started time.Time
}

func (x *transactionClient) fail(format string, arguments ...any) bool {
	x.t.Errorf(format, arguments...)
	return false
}

func (x *transactionClient) readPoint(account int) (observation, bool) {
	reply, err := x.c.call(getRequest(accountKey(account)))
	if err != nil || len(reply) == 0 || reply[0] != statusOK {
		return observation{}, x.fail("a get of %s answered %q, %v", accountKey(account), reply, err)
	}
	f := fields{rest: reply[1:], whole: true}
	o := observation{account: account, found: f.byte() == 1}
	if o.found {
		o.version = f.uint64()
		f.byte()
		o.value = string(f.bytes())
	}
	return o, true
}

// readRange reads the accounts from first to last, exclusive, in one range scan.
func (x *transactionClient) readRange(first, last int) (observation, bool) {
	end := ""
	if last < universeKeys {
		end = accountKey(last)
	}
	reply, err := x.c.call(rangeScanRequest(accountKey(first), end, 0, "", everything))
	if err != nil || len(reply) == 0 || reply[0] != statusOK {
		return observation{}, x.fail("a range scan answered %q, %v", reply, err)
	}
	f := fields{rest: reply[1:], whole: true}
	o := observation{onRange: true, first: first, last: last, since: f.uint64()}
	f.byte()
	for range f.uint32() {
		key := string(f.bytes())
		f.uint64()
		value := string(f.bytes())
		for account := range universeKeys {
			if accountKey(account) == key {
				o.present[account], o.values[account] = true, value
			}
		}
	}
	return o, true
}

// readCount counts the keys of the accounts, which the Sequence request and the count request answer as pipelined requests.
func (x *transactionClient) readCount() (observation, bool) {
	if x.c.send([]byte{operationSequence}) != nil || x.c.send(countRequest("acct/", groupingNone, 0)) != nil {
		return observation{}, x.fail("a send failed")
	}
	sequence, err := x.c.receive()
	counted, countErr := x.c.receive()
	if err != nil || countErr != nil || len(sequence) != 9 || sequence[0] != statusOK || len(counted) != 9 || counted[0] != statusOK {
		return observation{}, x.fail("the sequence and the count answered %q and %q, %v, %v", sequence, counted, err, countErr)
	}
	f, g := fields{rest: sequence[1:], whole: true}, fields{rest: counted[1:], whole: true}
	return observation{onRange: true, isCount: true, first: 0, last: accountCount, since: f.uint64(), count: int(g.uint64())}, true
}

// commit sends the transaction's read set and writes and returns the transaction.
func (x *transactionClient) commit(reads []observation, writes []accountWrite) (transactionResult, bool) {
	var conditions []condition
	for _, o := range reads {
		conditions = append(conditions, o.condition())
	}
	var effects []effect
	for _, w := range writes {
		if w.deleted {
			effects = append(effects, effect{operation: effectDelete, key: []byte(accountKey(w.account))})
		} else {
			effects = append(effects, effect{operation: effectPut, key: []byte(accountKey(w.account)), value: []byte(w.value)})
		}
	}
	made := transactionResult{reads: reads, writes: writes, sent: time.Since(x.started).Nanoseconds()}
	reply, err := x.c.call(transactionRequest(conditions, effects))
	made.returned = time.Since(x.started).Nanoseconds()
	if err != nil || len(reply) == 0 || reply[0] > statusRefused {
		return made, x.fail("a transaction answered %q, %v", reply, err)
	}
	if made.applied = reply[0] == statusOK; made.applied && len(writes) > 0 {
		f := fields{rest: reply[1:], whole: true}
		made.sequence = f.uint64()
	}
	return made, true
}

func balance(o observation, account int) (int, bool) {
	value, found := o.value, o.found
	if o.onRange {
		value, found = o.values[account], o.present[account]
	}
	if !found {
		return 0, false
	}
	n, err := strconv.Atoi(value)
	return n, err == nil
}

// Each type of transaction reads a set of keys, and a type that writes keeps the sum of the balances.
const (
	transferByPoints = iota
	transferByRange
	openOrClose
	readAllByPoints
	readAllByCount
	transactionTypes
)

// run makes one transaction of a type, and reports false when a request failed.
func (x *transactionClient) run(transactionType int) (transactionResult, bool) {
	switch transactionType {
	case transferByPoints:
		from, to := x.random.IntN(accountCount), x.random.IntN(accountCount)
		fromRead, ok := x.readPoint(from)
		if !ok {
			return transactionResult{}, false
		}
		toRead, ok := x.readPoint(to)
		if !ok {
			return transactionResult{}, false
		}
		reads := []observation{fromRead, toRead}
		have, found := balance(fromRead, 0)
		if _, there := balance(toRead, 0); from == to || !found || !there || have == 0 {
			return x.commit(reads, nil)
		}
		amount := 1 + x.random.IntN(have)
		other, _ := balance(toRead, 0)
		return x.commit(reads, []accountWrite{{account: from, value: fmt.Sprint(have - amount)}, {account: to, value: fmt.Sprint(other + amount)}})
	case transferByRange:
		first, last := x.random.IntN(accountCount), 1+x.random.IntN(accountCount)
		if first >= last {
			first, last = 0, accountCount
		}
		o, ok := x.readRange(first, last)
		if !ok {
			return transactionResult{}, false
		}
		from, to := first+x.random.IntN(last-first), first+x.random.IntN(last-first)
		have, found := balance(o, from)
		other, there := balance(o, to)
		if from == to || !found || !there || have == 0 {
			return x.commit([]observation{o}, nil)
		}
		amount := 1 + x.random.IntN(have)
		return x.commit([]observation{o}, []accountWrite{{account: from, value: fmt.Sprint(have - amount)}, {account: to, value: fmt.Sprint(other + amount)}})
	case openOrClose:
		total, ok := x.readPoint(accountCount)
		if !ok {
			return transactionResult{}, false
		}
		o, ok := x.readRange(0, accountCount)
		if !ok {
			return transactionResult{}, false
		}
		reads := []observation{total, o}
		var open, closed []int
		for account := range accountCount {
			if o.present[account] {
				open = append(open, account)
			} else {
				closed = append(closed, account)
			}
		}
		count := len(open)
		if !total.found || total.value != fmt.Sprint(count) || count == 0 {
			return x.commit(reads, nil)
		}
		other := open[x.random.IntN(count)]
		held, _ := balance(o, other)
		if len(closed) == 0 || count > 2 && x.random.IntN(2) == 0 {
			if count == 1 {
				return x.commit(reads, nil)
			}
			gone := open[x.random.IntN(count)]
			for gone == other {
				gone = open[x.random.IntN(count)]
			}
			moved, _ := balance(o, gone)
			return x.commit(reads, []accountWrite{{account: gone, deleted: true}, {account: other, value: fmt.Sprint(held + moved)}, {account: accountCount, value: fmt.Sprint(count - 1)}})
		}
		made := closed[x.random.IntN(len(closed))]
		half := held / 2
		return x.commit(reads, []accountWrite{{account: made, value: fmt.Sprint(half)}, {account: other, value: fmt.Sprint(held - half)}, {account: accountCount, value: fmt.Sprint(count + 1)}})
	case readAllByPoints:
		var reads []observation
		for _, account := range x.random.Perm(universeKeys) {
			o, ok := x.readPoint(account)
			if !ok {
				return transactionResult{}, false
			}
			reads = append(reads, o)
		}
		return x.commit(reads, nil)
	}
	o, ok := x.readCount()
	if !ok {
		return transactionResult{}, false
	}
	return x.commit([]observation{o}, nil)
}
