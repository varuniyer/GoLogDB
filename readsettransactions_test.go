package main

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// A stateOfAccount is the model's state of one account: whether it holds a value, the value, and the sequence
// number of its last change, which is the version of a held value. A deletion is a change too.
type stateOfAccount struct {
	found     bool
	value     string
	changedAt uint64
}

// A storeState is the model's state of the universe and the highest sequence number of any change.
type storeState struct {
	states [universeKeys]stateOfAccount
	latest uint64
}

// A transactionInput is a call of the history: a transaction with the reads that it recorded and the
// writes that it sent, or, for a setup, the one put of an account.
type transactionInput struct {
	setup  bool
	reads  []observation
	writes []accountWrite
}

// A transactionOutput is the commit's reply. A refused transaction has applied false.
type transactionOutput struct {
	applied  bool
	sequence uint64
}

// stillCurrent reports whether a read still holds in a state: a point read sees the version it read or the
// absence it read, and a range read finds no change after its sequence number in the range.
func (o observation) stillCurrent(held storeState) bool {
	if !o.onRange {
		s := held.states[o.account]
		return s.found == o.found && (!o.found || s.changedAt == o.version)
	}
	for account := o.first; account < o.last; account++ {
		if held.states[account].changedAt > o.since {
			return false
		}
	}
	return true
}

// consistent reports whether a read's result equals the state, which a still-current read does by its
// construction when the server is right.
func (o observation) consistent(held storeState) bool {
	switch {
	case o.isCount:
		count := 0
		for account := o.first; account < o.last; account++ {
			if held.states[account].found {
				count++
			}
		}
		return count == o.count
	case o.onRange:
		for account := o.first; account < o.last; account++ {
			if held.states[account].found != o.present[account] || o.present[account] && held.states[account].value != o.values[account] {
				return false
			}
		}
		return true
	}
	return held.states[o.account].found == o.found && (!o.found || held.states[o.account].value == o.value)
}

// readSetTransactionModel specifies read-set transactions. A transaction applies when each read is still current and consistent
// in the state at its commit, and then its writes take the commit's sequence number, and it is refused when some
// read is outdated. The verdict is exact, because the history stays within the deleted-key table's cap.
var readSetTransactionModel = porcupine.Model{
	Init: func() any { return storeState{} },
	Step: func(state, called, answered any) (bool, any) {
		held, c, o := state.(storeState), called.(transactionInput), answered.(transactionOutput)
		if c.setup {
			w := c.writes[0]
			if o.sequence <= held.latest {
				return false, held
			}
			held.states[w.account], held.latest = stateOfAccount{true, w.value, o.sequence}, o.sequence
			return true, held
		}
		outdated := false
		for _, read := range c.reads {
			if !read.stillCurrent(held) {
				outdated = true
			} else if o.applied && !read.consistent(held) {
				return false, held
			}
		}
		if !o.applied {
			return outdated, held
		}
		if outdated {
			return false, held
		}
		if len(c.writes) == 0 {
			return true, held
		}
		if o.sequence <= held.latest {
			return false, held
		}
		for _, w := range c.writes {
			held.states[w.account] = stateOfAccount{!w.deleted, w.value, o.sequence}
		}
		held.latest = o.sequence
		return true, held
	},
}

// runTransactions starts the clients, each of which makes the attempts of random types, and returns the
// history of the attempts and of the setup that came before them.
func runTransactions(t *testing.T, clients, attempts int) (history []porcupine.Operation, address string) {
	_, address = startServer(t, nil, keepLimits)
	setup := newProject(t, address, nil, "one")
	started := time.Now()
	for account := range openedAccounts + 1 {
		value := fmt.Sprint(initialBalance)
		if account == openedAccounts {
			account, value = accountCount, fmt.Sprint(openedAccounts)
		}
		sent := time.Since(started).Nanoseconds()
		sequence := setup.must(t, statusOK, putRequest(accountKey(account), value)).uint64()
		history = append(history, porcupine.Operation{Input: transactionInput{setup: true, writes: []accountWrite{{account: account, value: value}}},
			Call: sent, Output: transactionOutput{applied: true, sequence: sequence}, Return: time.Since(started).Nanoseconds()})
	}
	var recording sync.Mutex
	var running sync.WaitGroup
	for client := range clients {
		c := login(t, address, nil, "one", "one password")
		x := &transactionClient{t: t, c: c, random: rand.New(rand.NewPCG(uint64(client), 11)), started: started}
		running.Go(func() {
			for range attempts {
				done, ok := x.run(x.random.IntN(transactionTypes))
				if !ok {
					return
				}
				recording.Lock()
				history = append(history, porcupine.Operation{ClientId: client, Input: transactionInput{reads: done.reads, writes: done.writes},
					Call: done.sent, Output: transactionOutput{applied: done.applied, sequence: done.sequence}, Return: done.returned})
				recording.Unlock()
			}
		})
	}
	running.Wait()
	return history, address
}

func TestConcurrentTransactionsAreSerializable(t *testing.T) {
	history, _ := runTransactions(t, 8, 200)
	applied, refused, writing := 0, 0, 0
	for _, entry := range history {
		if reply := entry.Output.(transactionOutput); reply.applied {
			applied++
			writing += min(len(entry.Input.(transactionInput).writes), 1)
		} else {
			refused++
		}
	}
	if applied < 100 || refused < 20 || writing < 50 {
		t.Fatalf("the history holds %d applied transactions, %d of them with writes, and %d refused", applied, writing, refused)
	}
	if !porcupine.CheckOperations(readSetTransactionModel, history) {
		t.Fatal("the model refuses the history of the transactions")
	}
	t.Logf("The history holds %d applied transactions, %d of them with writes, and %d refused.", applied, writing, refused)
	// A history with one reply changed must fail, which shows that the model can refuse.
	flipped := func(change func(entry *porcupine.Operation) bool) bool {
		changed := append([]porcupine.Operation(nil), history...)
		for i := len(changed) - 1; i >= 0; i-- {
			if change(&changed[i]) {
				return porcupine.CheckOperations(readSetTransactionModel, changed)
			}
		}
		return true
	}
	if flipped(func(entry *porcupine.Operation) bool {
		call, reply := entry.Input.(transactionInput), entry.Output.(transactionOutput)
		if !reply.applied || len(call.reads) == 0 || call.reads[0].onRange || !call.reads[0].found {
			return false
		}
		call.reads = append([]observation(nil), call.reads...)
		call.reads[0].value += "0"
		entry.Input = call
		return true
	}) {
		t.Fatal("the model accepts a history in which an applied transaction read a value that the store did not hold")
	}
	// An applied transaction with writes that no other applied transaction with writes overlaps in time commits in a
	// state that no order of the history changes, so the model must find its reads still current and refuse its refusal.
	if flipped(func(entry *porcupine.Operation) bool {
		reply := entry.Output.(transactionOutput)
		if !reply.applied || len(entry.Input.(transactionInput).writes) == 0 || entry.Input.(transactionInput).setup {
			return false
		}
		for i := range history {
			other := history[i]
			if (other.ClientId != entry.ClientId || other.Call != entry.Call) && other.Output.(transactionOutput).applied &&
				len(other.Input.(transactionInput).writes) > 0 && other.Call < entry.Return && other.Return > entry.Call {
				return false
			}
		}
		entry.Output = transactionOutput{}
		return true
	}) {
		t.Fatal("the model accepts a history in which the last applied transaction with writes was refused")
	}
	if flipped(func(entry *porcupine.Operation) bool {
		reply := entry.Output.(transactionOutput)
		if reply.applied || len(entry.Input.(transactionInput).writes) == 0 {
			return false
		}
		entry.Output = transactionOutput{applied: true, sequence: 1 << 40}
		return true
	}) {
		t.Fatal("the model accepts a history in which the last refused transaction with writes was applied")
	}
}

// TestTransactionModelRefusesAnUnnecessaryRefusal checks the model on a history of one setup and one
// refused transaction whose read is still current, which no order of the history justifies.
func TestTransactionModelRefusesAnUnnecessaryRefusal(t *testing.T) {
	setup := porcupine.Operation{Input: transactionInput{setup: true, writes: []accountWrite{{account: 0, value: "1"}}},
		Call: 0, Output: transactionOutput{applied: true, sequence: 1}, Return: 1}
	refused := porcupine.Operation{ClientId: 1, Input: transactionInput{reads: []observation{{account: 0, found: true, value: "1", version: 1}}, writes: []accountWrite{{account: 0, value: "2"}}},
		Call: 2, Output: transactionOutput{}, Return: 3}
	if porcupine.CheckOperations(readSetTransactionModel, []porcupine.Operation{setup, refused}) {
		t.Fatal("the model accepts a refusal of a transaction whose reads were still current")
	}
	refused.Output = transactionOutput{applied: true, sequence: 2}
	if !porcupine.CheckOperations(readSetTransactionModel, []porcupine.Operation{setup, refused}) {
		t.Fatal("the model refuses an applied transaction whose reads were still current")
	}
}
