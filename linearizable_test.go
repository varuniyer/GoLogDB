package main

import (
	"crypto/tls"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// A kvInput is one request of the history: a get, a put, a delete, or a put under the condition
// that the key is at a version.
type kvInput struct {
	operation byte
	key       string
	value     string
	expected  uint64
}

// A kvOutput is what the server answered. applied is false for a refused condition.
type kvOutput struct {
	found, applied bool
	value          string
	version        uint64
}

// A kvState is the model's state of one key. latest is the version of the key's last change,
// which every later change exceeds.
type kvState struct {
	found  bool
	value  string
	latest uint64
}

var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, entry := range history {
			key := entry.Input.(kvInput).key
			byKey[key] = append(byKey[key], entry)
		}
		var partitions [][]porcupine.Operation
		for _, partition := range byKey {
			partitions = append(partitions, partition)
		}
		return partitions
	},
	Init: func() any { return kvState{} },
	Step: func(state, called, answered any) (bool, any) {
		held, c, o := state.(kvState), called.(kvInput), answered.(kvOutput)
		switch c.operation {
		case opGet:
			return o.found == held.found && (!o.found || o.value == held.value && o.version == held.latest), held
		case opPut:
			return o.version > held.latest, kvState{true, c.value, o.version}
		case opDelete:
			return o.version > held.latest, kvState{false, "", o.version}
		}
		if !held.found || held.latest != c.expected {
			return !o.applied, held
		}
		return o.applied && o.version > held.latest, kvState{true, c.value, o.version}
	},
}

func TestConcurrentClientsSeeALinearizableHistory(t *testing.T) {
	const clients, requestsOfEach = 12, 250
	serverSide, clientSide := newCertificate(t, t.TempDir())
	for name, sides := range map[string][2]*tls.Config{"TCP": {nil, nil}, "TLS": {serverSide, clientSide}} {
		t.Run(name, func(t *testing.T) {
			_, address := startServer(t, sides[0], keepLimits)
			newProject(t, address, sides[1], "one")
			var history []porcupine.Operation
			var recording sync.Mutex
			var running sync.WaitGroup
			start := time.Now()
			for client := range clients {
				c := login(t, address, sides[1], "one", "one password")
				random := rand.New(rand.NewPCG(uint64(client), 7))
				running.Go(func() {
					seen := map[string]uint64{}
					for i := range requestsOfEach {
						called := kvInput{operation: []byte{opGet, opPut, opDelete, opTransaction, opTransaction, opPut}[random.IntN(6)], key: fmt.Sprint("k", random.IntN(4))}
						var body []byte
						switch called.operation {
						case opGet:
							body = getRequest(called.key)
						case opPut:
							called.value = fmt.Sprint(client, "-", i)
							body = putRequest(called.key, called.value)
						case opDelete:
							body = deleteRequest(called.key)
						case opTransaction:
							called.value, called.expected = fmt.Sprint(client, "-", i), seen[called.key]
							body = transactionRequest([]condition{{key: []byte(called.key), version: called.expected}},
								[]effect{{operation: effectPut, key: []byte(called.key), value: []byte(called.value)}})
						}
						sent := time.Since(start).Nanoseconds()
						reply, err := c.call(body)
						returned := time.Since(start).Nanoseconds()
						if err != nil || len(reply) == 0 || reply[0] > statusRefused {
							t.Errorf("the request %q answers %q, %v", body, reply, err)
							return
						}
						f := fields{rest: reply[1:], whole: true}
						answered := kvOutput{applied: reply[0] == statusOK}
						switch {
						case called.operation != opGet && answered.applied:
							answered.version = f.uint64()
						case called.operation == opGet && f.byte() == 1:
							answered.found, answered.version = true, f.uint64()
							f.byte()
							answered.value = string(f.bytes())
						}
						if answered.version != 0 {
							seen[called.key] = answered.version
						}
						recording.Lock()
						history = append(history, porcupine.Operation{ClientId: client, Input: called, Call: sent, Output: answered, Return: returned})
						recording.Unlock()
					}
				})
			}
			running.Wait()
			applied := 0
			for _, entry := range history {
				if entry.Input.(kvInput).operation == opTransaction && entry.Output.(kvOutput).applied {
					applied++
				}
			}
			if len(history) != clients*requestsOfEach || applied < 20 {
				t.Fatalf("the history holds %d operations and %d applied conditional puts", len(history), applied)
			}
			if !porcupine.CheckOperations(kvModel, history) {
				t.Fatal("the model refuses the history of the clients")
			}
			// A history with one answer changed must fail, which shows that the model can refuse.
			for i, entry := range history {
				if answered := entry.Output.(kvOutput); entry.Input.(kvInput).operation == opGet && answered.found {
					answered.version++
					history[i].Output = answered
					break
				}
			}
			if porcupine.CheckOperations(kvModel, history) {
				t.Fatal("the model accepts a history in which a get returns the version after the one that its key holds")
			}
		})
	}
}
