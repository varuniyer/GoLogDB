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
	accountSlots   = 8
	slots          = accountSlots + 1
	openedAccounts = 6
	initialBalance = 100
)

// slotKey returns the key of a slot. The keys of the slots sort in the order of the slots.
func slotKey(slot int) string {
	if slot == accountSlots {
		return "n"
	}
	return fmt.Sprint("acct/", slot)
}

// An observation is one read of a transaction. A point read holds the key's slot, whether it was found, its
// value, and its version. A range read holds the slots from first to last, exclusive, with the sequence
// number it was read at and either the listing it returned or, for a count, the number it returned.
type observation struct {
	onRange, isCount bool
	slot             int
	found            bool
	value            string
	version          uint64
	first, last      int
	since            uint64
	values           [slots]string
	present          [slots]bool
	count            int
}

// condition returns the condition of the read set that this read adds. A range condition with an empty end
// reaches the end of the project's keys, which a read that includes n uses.
func (o observation) condition() condition {
	switch {
	case o.onRange:
		var end []byte
		if o.last < slots {
			end = []byte(slotKey(o.last))
		}
		return condition{key: []byte(slotKey(o.first)), end: end, onRange: true, since: o.since}
	case o.found:
		return condition{key: []byte(slotKey(o.slot)), version: o.version}
	}
	return condition{key: []byte(slotKey(o.slot)), absent: true}
}

// A slotWrite is one effect of a transaction on a slot.
type slotWrite struct {
	slot    int
	value   string
	deleted bool
}

// A transaction holds what a client did in one transaction: its reads, its writes, and the commit's outcome. sent and
// returned are the times of the commit's request and reply.
type transaction struct {
	reads          []observation
	writes         []slotWrite
	applied        bool
	sequence       uint64
	sent, returned int64
}

// A transactor runs the transactions of one connection.
type transactor struct {
	t       testing.TB
	c       *testClient
	random  *rand.Rand
	started time.Time
}

func (x *transactor) fail(format string, arguments ...any) bool {
	x.t.Errorf(format, arguments...)
	return false
}

func (x *transactor) readPoint(slot int) (observation, bool) {
	reply, err := x.c.call(getRequest(slotKey(slot)))
	if err != nil || len(reply) == 0 || reply[0] != statusOK {
		return observation{}, x.fail("a get of %s answered %q, %v", slotKey(slot), reply, err)
	}
	f := fields{rest: reply[1:], whole: true}
	o := observation{slot: slot, found: f.byte() == 1}
	if o.found {
		o.version = f.uint64()
		f.byte()
		o.value = string(f.bytes())
	}
	return o, true
}

// readRange reads the slots from first to last, exclusive, in one range scan.
func (x *transactor) readRange(first, last int) (observation, bool) {
	end := ""
	if last < slots {
		end = slotKey(last)
	}
	reply, err := x.c.call(rangeScanRequest(slotKey(first), end, 0, "", everything))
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
		for slot := range slots {
			if slotKey(slot) == key {
				o.present[slot], o.values[slot] = true, value
			}
		}
	}
	return o, true
}

// readCount counts the keys of the accounts, which the Sequence request and the count request answer in one burst.
func (x *transactor) readCount() (observation, bool) {
	if x.c.send([]byte{operationSequence}) != nil || x.c.send(countRequest("acct/", groupingNone, 0)) != nil {
		return observation{}, x.fail("a send failed")
	}
	sequence, err := x.c.receive()
	counted, err2 := x.c.receive()
	if err != nil || err2 != nil || len(sequence) != 9 || sequence[0] != statusOK || len(counted) != 9 || counted[0] != statusOK {
		return observation{}, x.fail("the sequence and the count answered %q and %q, %v, %v", sequence, counted, err, err2)
	}
	f, g := fields{rest: sequence[1:], whole: true}, fields{rest: counted[1:], whole: true}
	return observation{onRange: true, isCount: true, first: 0, last: accountSlots, since: f.uint64(), count: int(g.uint64())}, true
}

// commit sends the transaction's read set and writes and returns the transaction.
func (x *transactor) commit(reads []observation, writes []slotWrite) (transaction, bool) {
	var conditions []condition
	for _, o := range reads {
		conditions = append(conditions, o.condition())
	}
	var effects []effect
	for _, w := range writes {
		if w.deleted {
			effects = append(effects, effect{operation: effectDelete, key: []byte(slotKey(w.slot))})
		} else {
			effects = append(effects, effect{operation: effectPut, key: []byte(slotKey(w.slot)), value: []byte(w.value)})
		}
	}
	made := transaction{reads: reads, writes: writes, sent: time.Since(x.started).Nanoseconds()}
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

func balance(o observation, slot int) (int, bool) {
	value, found := o.value, o.found
	if o.onRange {
		value, found = o.values[slot], o.present[slot]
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
	typesOfTransaction
)

// run makes one transaction of a type, and reports false when a request failed.
func (x *transactor) run(typeOfTransaction int) (transaction, bool) {
	switch typeOfTransaction {
	case transferByPoints:
		from, to := x.random.IntN(accountSlots), x.random.IntN(accountSlots)
		fromRead, ok := x.readPoint(from)
		if !ok {
			return transaction{}, false
		}
		toRead, ok := x.readPoint(to)
		if !ok {
			return transaction{}, false
		}
		reads := []observation{fromRead, toRead}
		have, found := balance(fromRead, 0)
		if _, there := balance(toRead, 0); from == to || !found || !there || have == 0 {
			return x.commit(reads, nil)
		}
		amount := 1 + x.random.IntN(have)
		other, _ := balance(toRead, 0)
		return x.commit(reads, []slotWrite{{slot: from, value: fmt.Sprint(have - amount)}, {slot: to, value: fmt.Sprint(other + amount)}})
	case transferByRange:
		first, last := x.random.IntN(accountSlots), 1+x.random.IntN(accountSlots)
		if first >= last {
			first, last = 0, accountSlots
		}
		o, ok := x.readRange(first, last)
		if !ok {
			return transaction{}, false
		}
		from, to := first+x.random.IntN(last-first), first+x.random.IntN(last-first)
		have, found := balance(o, from)
		other, there := balance(o, to)
		if from == to || !found || !there || have == 0 {
			return x.commit([]observation{o}, nil)
		}
		amount := 1 + x.random.IntN(have)
		return x.commit([]observation{o}, []slotWrite{{slot: from, value: fmt.Sprint(have - amount)}, {slot: to, value: fmt.Sprint(other + amount)}})
	case openOrClose:
		total, ok := x.readPoint(accountSlots)
		if !ok {
			return transaction{}, false
		}
		o, ok := x.readRange(0, accountSlots)
		if !ok {
			return transaction{}, false
		}
		reads := []observation{total, o}
		var open, closed []int
		for slot := range accountSlots {
			if o.present[slot] {
				open = append(open, slot)
			} else {
				closed = append(closed, slot)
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
			return x.commit(reads, []slotWrite{{slot: gone, deleted: true}, {slot: other, value: fmt.Sprint(held + moved)}, {slot: accountSlots, value: fmt.Sprint(count - 1)}})
		}
		made := closed[x.random.IntN(len(closed))]
		half := held / 2
		return x.commit(reads, []slotWrite{{slot: made, value: fmt.Sprint(half)}, {slot: other, value: fmt.Sprint(held - half)}, {slot: accountSlots, value: fmt.Sprint(count + 1)}})
	case readAllByPoints:
		var reads []observation
		for _, slot := range x.random.Perm(slots) {
			o, ok := x.readPoint(slot)
			if !ok {
				return transaction{}, false
			}
			reads = append(reads, o)
		}
		return x.commit(reads, nil)
	}
	o, ok := x.readCount()
	if !ok {
		return transaction{}, false
	}
	return x.commit([]observation{o}, nil)
}
