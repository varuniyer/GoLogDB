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
func (observed observation) condition() condition {
	switch {
	case observed.onRange:
		var end []byte
		if observed.last < universeKeys {
			end = []byte(accountKey(observed.last))
		}
		return condition{key: []byte(accountKey(observed.first)), end: end, onRange: true, since: observed.since}
	case observed.found:
		return condition{key: []byte(accountKey(observed.account)), version: observed.version}
	}
	return condition{key: []byte(accountKey(observed.account)), absent: true}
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

func (client *transactionClient) fail(format string, arguments ...any) bool {
	client.t.Errorf(format, arguments...)
	return false
}

func (client *transactionClient) readPoint(account int) (observation, bool) {
	reply, err := client.c.call(getRequest(accountKey(account)))
	if err != nil || len(reply) == 0 || reply[0] != statusOK {
		return observation{}, client.fail("a get of %s answered %q, %v", accountKey(account), reply, err)
	}
	frameFields := fields{rest: reply[1:], whole: true}
	observed := observation{account: account, found: frameFields.byte() == 1}
	if observed.found {
		observed.version = frameFields.uint64()
		frameFields.byte()
		observed.value = string(frameFields.bytes())
	}
	return observed, true
}

// readRange reads the accounts from first to last, exclusive, in one range scan.
func (client *transactionClient) readRange(first, last int) (observation, bool) {
	end := ""
	if last < universeKeys {
		end = accountKey(last)
	}
	reply, err := client.c.call(rangeScanRequest(accountKey(first), end, 0, "", everything))
	if err != nil || len(reply) == 0 || reply[0] != statusOK {
		return observation{}, client.fail("a range scan answered %q, %v", reply, err)
	}
	frameFields := fields{rest: reply[1:], whole: true}
	observed := observation{onRange: true, first: first, last: last, since: frameFields.uint64()}
	frameFields.byte()
	for range frameFields.uint32() {
		key := string(frameFields.bytes())
		frameFields.uint64()
		value := string(frameFields.bytes())
		for account := range universeKeys {
			if accountKey(account) == key {
				observed.present[account], observed.values[account] = true, value
			}
		}
	}
	return observed, true
}

// readCount counts the keys of the accounts, which the Sequence request and the count request answer as pipelined requests.
func (client *transactionClient) readCount() (observation, bool) {
	if client.c.send([]byte{operationSequence}) != nil || client.c.send(countRequest("acct/", groupingNone, 0)) != nil {
		return observation{}, client.fail("a send failed")
	}
	sequence, err := client.c.receive()
	counted, countErr := client.c.receive()
	if err != nil || countErr != nil || len(sequence) != 9 || sequence[0] != statusOK || len(counted) != 9 || counted[0] != statusOK {
		return observation{}, client.fail("the sequence and the count answered %q and %q, %v, %v", sequence, counted, err, countErr)
	}
	sequenceFields, countFields := fields{rest: sequence[1:], whole: true}, fields{rest: counted[1:], whole: true}
	return observation{onRange: true, isCount: true, first: 0, last: accountCount, since: sequenceFields.uint64(), count: int(countFields.uint64())}, true
}

// commit sends the transaction's read set and writes and returns the transaction.
func (client *transactionClient) commit(reads []observation, writes []accountWrite) (transactionResult, bool) {
	var conditions []condition
	for _, observed := range reads {
		conditions = append(conditions, observed.condition())
	}
	var effects []effect
	for _, balanceWrite := range writes {
		if balanceWrite.deleted {
			effects = append(effects, effect{operation: effectDelete, key: []byte(accountKey(balanceWrite.account))})
		} else {
			effects = append(effects, effect{operation: effectPut, key: []byte(accountKey(balanceWrite.account)), value: []byte(balanceWrite.value)})
		}
	}
	made := transactionResult{reads: reads, writes: writes, sent: time.Since(client.started).Nanoseconds()}
	reply, err := client.c.call(transactionRequest(conditions, effects))
	made.returned = time.Since(client.started).Nanoseconds()
	if err != nil || len(reply) == 0 || reply[0] > statusRefused {
		return made, client.fail("a transaction answered %q, %v", reply, err)
	}
	if made.applied = reply[0] == statusOK; made.applied && len(writes) > 0 {
		frameFields := fields{rest: reply[1:], whole: true}
		made.sequence = frameFields.uint64()
	}
	return made, true
}

func balance(observed observation, account int) (int, bool) {
	value, found := observed.value, observed.found
	if observed.onRange {
		value, found = observed.values[account], observed.present[account]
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
func (client *transactionClient) run(transactionType int) (transactionResult, bool) {
	switch transactionType {
	case transferByPoints:
		from, to := client.random.IntN(accountCount), client.random.IntN(accountCount)
		fromRead, ok := client.readPoint(from)
		if !ok {
			return transactionResult{}, false
		}
		toRead, ok := client.readPoint(to)
		if !ok {
			return transactionResult{}, false
		}
		reads := []observation{fromRead, toRead}
		have, found := balance(fromRead, 0)
		if _, there := balance(toRead, 0); from == to || !found || !there || have == 0 {
			return client.commit(reads, nil)
		}
		amount := 1 + client.random.IntN(have)
		other, _ := balance(toRead, 0)
		return client.commit(reads, []accountWrite{{account: from, value: fmt.Sprint(have - amount)}, {account: to, value: fmt.Sprint(other + amount)}})
	case transferByRange:
		first, last := client.random.IntN(accountCount), 1+client.random.IntN(accountCount)
		if first >= last {
			first, last = 0, accountCount
		}
		observed, ok := client.readRange(first, last)
		if !ok {
			return transactionResult{}, false
		}
		from, to := first+client.random.IntN(last-first), first+client.random.IntN(last-first)
		have, found := balance(observed, from)
		other, there := balance(observed, to)
		if from == to || !found || !there || have == 0 {
			return client.commit([]observation{observed}, nil)
		}
		amount := 1 + client.random.IntN(have)
		return client.commit([]observation{observed}, []accountWrite{{account: from, value: fmt.Sprint(have - amount)}, {account: to, value: fmt.Sprint(other + amount)}})
	case openOrClose:
		total, ok := client.readPoint(accountCount)
		if !ok {
			return transactionResult{}, false
		}
		observed, ok := client.readRange(0, accountCount)
		if !ok {
			return transactionResult{}, false
		}
		reads := []observation{total, observed}
		var open, closed []int
		for account := range accountCount {
			if observed.present[account] {
				open = append(open, account)
			} else {
				closed = append(closed, account)
			}
		}
		count := len(open)
		if !total.found || total.value != fmt.Sprint(count) || count == 0 {
			return client.commit(reads, nil)
		}
		other := open[client.random.IntN(count)]
		held, _ := balance(observed, other)
		if len(closed) == 0 || count > 2 && client.random.IntN(2) == 0 {
			if count == 1 {
				return client.commit(reads, nil)
			}
			gone := open[client.random.IntN(count)]
			for gone == other {
				gone = open[client.random.IntN(count)]
			}
			moved, _ := balance(observed, gone)
			return client.commit(reads, []accountWrite{{account: gone, deleted: true}, {account: other, value: fmt.Sprint(held + moved)}, {account: accountCount, value: fmt.Sprint(count - 1)}})
		}
		made := closed[client.random.IntN(len(closed))]
		half := held / 2
		return client.commit(reads, []accountWrite{{account: made, value: fmt.Sprint(half)}, {account: other, value: fmt.Sprint(held - half)}, {account: accountCount, value: fmt.Sprint(count + 1)}})
	case readAllByPoints:
		var reads []observation
		for _, account := range client.random.Perm(universeKeys) {
			observed, ok := client.readPoint(account)
			if !ok {
				return transactionResult{}, false
			}
			reads = append(reads, observed)
		}
		return client.commit(reads, nil)
	}
	observed, ok := client.readCount()
	if !ok {
		return transactionResult{}, false
	}
	return client.commit([]observation{observed}, nil)
}
