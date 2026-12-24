package store

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

type keyValueInput struct {
	operation, key, value, conditionValue string
}

type keyValueOutput struct {
	value   string
	found   bool
	applied bool
}

type keyValueState struct {
	value string
	found bool
}

// linearizable requires an order of the clients' calls that a map explains, with each call placed
// between its start and its return. Checkpoints run beside the clients.
func linearizable(t *testing.T, store *Store, clients, each int) {
	var mutex sync.Mutex
	var history []porcupine.Operation
	var group sync.WaitGroup
	started := time.Now()
	stop, stopped := make(chan struct{}), make(chan struct{})
	checkpoints := 0
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Microsecond):
				if err := store.Checkpoint(); err != nil {
					t.Error(err)
					return
				}
				checkpoints++
			}
		}
	}()
	for clientNumber := range clients {
		group.Add(1)
		go func() {
			defer group.Done()
			random := rand.New(rand.NewPCG(uint64(clientNumber), 5))
			for range each {
				request := keyValueInput{key: fmt.Sprintf("key%d", random.IntN(4)), value: fmt.Sprint(random.IntN(5)), conditionValue: fmt.Sprint(random.IntN(5))}
				request.operation = []string{"get", "get", "put", "delete", "conditional put"}[random.IntN(5)]
				var answer keyValueOutput
				var err error
				called := time.Since(started).Nanoseconds()
				switch request.operation {
				case "get":
					err = store.View(func(reader Reader) error {
						value, _, found, err := reader.Get([]byte(request.key))
						answer.value, answer.found = string(value), found
						return err
					})
				case "put":
					err = commitStep(store, step{changes: []change{{key: request.key, value: []byte(request.value)}}})
				case "delete":
					err = commitStep(store, step{changes: []change{{key: request.key, isDelete: true}}})
				default:
					err = commitStep(store, step{changes: []change{{key: request.key, value: []byte(request.value)}}, condition: &valueCondition{key: request.key, value: request.conditionValue}})
					if answer.applied = err == nil; err == errCondition {
						err = nil
					}
				}
				returned := time.Since(started).Nanoseconds()
				if err != nil {
					t.Error(err)
					return
				}
				mutex.Lock()
				history = append(history, porcupine.Operation{ClientId: clientNumber, Input: request, Call: called, Output: answer, Return: returned})
				mutex.Unlock()
			}
		}()
	}
	group.Wait()
	close(stop)
	<-stopped
	result := porcupine.CheckOperationsTimeout(porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := map[string][]porcupine.Operation{}
			for _, recorded := range history {
				key := recorded.Input.(keyValueInput).key
				byKey[key] = append(byKey[key], recorded)
			}
			var parts [][]porcupine.Operation
			for _, part := range byKey {
				parts = append(parts, part)
			}
			return parts
		},
		Init: func() any { return keyValueState{} },
		Step: func(state, call, result any) (bool, any) {
			held, request, answer := state.(keyValueState), call.(keyValueInput), result.(keyValueOutput)
			switch request.operation {
			case "get":
				return answer.found == held.found && (!held.found || answer.value == held.value), held
			case "put":
				return true, keyValueState{request.value, true}
			case "delete":
				return true, keyValueState{}
			}
			// A conditional put takes effect only when the key holds the conditionValue value.
			if held.found && held.value == request.conditionValue {
				return answer.applied, keyValueState{request.value, true}
			}
			return !answer.applied, held
		},
	}, history, 2*time.Minute)
	if result != porcupine.Ok {
		t.Errorf("porcupine's verdict on %d operations is %v", len(history), result)
	}
	t.Logf("%d clients ran %d operations across %d checkpoints, and porcupine's verdict is %v.", clients, len(history), checkpoints, result)
}

func TestLinearizable(t *testing.T) {
	store, err := openGuarded(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	linearizable(t, store, 8, 400)
}

func TestLinearizableOnDisk(t *testing.T) {
	store, err := openGuarded(disk{}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	linearizable(t, store, 8, 150)
}

// A rangeInput is a request over the keys key0 to key7: a get, a put, a delete, a scan of a range,
// or a range delete. A range without hasEnd has no end key.
type rangeInput struct {
	operation, key, value, end string
	hasEnd, reverse            bool
	limit                      int
}

// A rangeOutput holds a get's value and found, a scan's entries and more, and a range delete's
// number deleted, last key, and more.
type rangeOutput struct {
	value, entries, last string
	found, more          bool
	deleted              int
}

// A rangeState holds each key of the universe.
type rangeState [8]keyValueState

// rangeLinearizable requires an order of the clients' calls that a map of eight keys explains, where
// the calls include scans of ranges and range deletes, with every key's state in the model.
func rangeLinearizable(t *testing.T, store *Store, clients, each int) {
	var mutex sync.Mutex
	var history []porcupine.Operation
	var group sync.WaitGroup
	started := time.Now()
	for clientNumber := range clients {
		group.Add(1)
		go func() {
			defer group.Done()
			random := rand.New(rand.NewPCG(uint64(clientNumber), 9))
			for range each {
				request := rangeInput{key: fmt.Sprint("key", random.IntN(8)), value: fmt.Sprint(random.IntN(5)), end: fmt.Sprint("key", random.IntN(9)), hasEnd: random.IntN(3) > 0,
					reverse: random.IntN(2) == 0, limit: []int{1, 2, 3, 100}[random.IntN(4)]}
				request.operation = []string{"get", "get", "put", "put", "put", "delete", "scan", "scan", "scan", "delete range"}[random.IntN(10)]
				var answer rangeOutput
				var err error
				called := time.Since(started).Nanoseconds()
				switch request.operation {
				case "get":
					err = store.View(func(reader Reader) error {
						value, _, found, err := reader.Get([]byte(request.key))
						answer.value, answer.found = string(value), found
						return err
					})
				case "put":
					err = commitStep(store, step{changes: []change{{key: request.key, value: []byte(request.value)}}})
				case "delete":
					err = commitStep(store, step{changes: []change{{key: request.key, isDelete: true}}})
				case "scan":
					err = store.View(func(reader Reader) error {
						entries, more, err := reader.Scan(Range{Start: []byte(request.key), End: []byte(request.end), HasEnd: request.hasEnd, Reverse: request.reverse}, false, request.limit)
						for _, entry := range entries {
							answer.entries += fmt.Sprintf("%s=%s ", entry.Key, entry.Value)
						}
						answer.more = more
						return err
					})
				default:
					err = store.Update(func(transaction *Transaction) error {
						var last []byte
						answer.deleted, last, answer.more = transaction.DeleteRange(Range{Start: []byte(request.key), End: []byte(request.end), HasEnd: request.hasEnd}, request.limit)
						answer.last = string(last)
						return nil
					})
				}
				returned := time.Since(started).Nanoseconds()
				if err != nil {
					t.Error(err)
					return
				}
				mutex.Lock()
				history = append(history, porcupine.Operation{ClientId: clientNumber, Input: request, Call: called, Output: answer, Return: returned})
				mutex.Unlock()
			}
		}()
	}
	group.Wait()
	model := porcupine.Model{
		Init: func() any { return rangeState{} },
		Step: func(state, call, result any) (bool, any) {
			held, request, answer := state.(rangeState), call.(rangeInput), result.(rangeOutput)
			number := int(request.key[3] - '0')
			switch request.operation {
			case "get":
				return answer.found == held[number].found && (!held[number].found || answer.value == held[number].value), held
			case "put":
				held[number] = keyValueState{request.value, true}
				return true, held
			case "delete":
				held[number] = keyValueState{}
				return true, held
			}
			// A range delete runs in key order whatever the request's reverse field holds.
			request.reverse = request.reverse && request.operation == "scan"
			var members []int
			for number := range held {
				if key := fmt.Sprint("key", number); held[number].found && key >= request.key && (!request.hasEnd || key < request.end) {
					members = append(members, number)
				}
			}
			if request.reverse {
				slices.Reverse(members)
			}
			chosen := members[:min(request.limit, len(members))]
			if request.operation == "scan" {
				entries := ""
				for _, member := range chosen {
					entries += fmt.Sprintf("key%d=%s ", member, held[member].value)
				}
				return answer.entries == entries && answer.more == (len(members) > len(chosen)), held
			}
			if answer.deleted != len(chosen) || answer.more != (len(members) > len(chosen)) {
				return false, held
			}
			for _, member := range chosen {
				held[member] = keyValueState{}
			}
			return answer.last == "" && len(chosen) == 0 || len(chosen) > 0 && answer.last == fmt.Sprint("key", chosen[len(chosen)-1]), held
		},
	}
	result := porcupine.CheckOperationsTimeout(model, history, 2*time.Minute)
	if result != porcupine.Ok {
		t.Errorf("porcupine's verdict on %d operations is %v", len(history), result)
	}
	t.Logf("%d clients ran %d operations, and porcupine's verdict is %v.", clients, len(history), result)
	// A history in which one scan lists a key that the test added must fail, which shows that the model can refuse.
	for i, entry := range history {
		if answer := entry.Output.(rangeOutput); entry.Input.(rangeInput).operation == "scan" && answer.entries != "" {
			answer.entries += "key9=0 "
			history[i].Output = answer
			break
		}
	}
	if porcupine.CheckOperationsTimeout(model, history, 2*time.Minute) == porcupine.Ok {
		t.Error("the model accepts a history in which a scan lists a key that only the test added")
	}
}

func TestRangeLinearizable(t *testing.T) {
	store, err := openGuarded(newMemoryFileSystem(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	rangeLinearizable(t, store, 8, 250)
}

func TestRangeLinearizableOnDisk(t *testing.T) {
	store, err := openGuarded(disk{}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rangeLinearizable(t, store, 8, 100)
}
