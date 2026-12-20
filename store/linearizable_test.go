package store

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

type kvInput struct {
	op, key, value, conditionValue string
}

type kvOutput struct {
	value   string
	found   bool
	applied bool
}

type kvState struct {
	value string
	found bool
}

// linearizable requires an order of the clients' calls that a map explains, with each call placed
// between its start and its return. Compactions run beside the clients.
func linearizable(t *testing.T, s *Store, clients, each int) {
	var mu sync.Mutex
	var history []porcupine.Operation
	var group sync.WaitGroup
	started := time.Now()
	stop, stopped := make(chan struct{}), make(chan struct{})
	compactions := 0
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Microsecond):
				if err := s.Compact(); err != nil {
					t.Error(err)
					return
				}
				compactions++
			}
		}
	}()
	for client := range clients {
		group.Add(1)
		go func() {
			defer group.Done()
			random := rand.New(rand.NewPCG(uint64(client), 5))
			for range each {
				request := kvInput{key: fmt.Sprintf("key%d", random.IntN(4)), value: fmt.Sprint(random.IntN(5)), conditionValue: fmt.Sprint(random.IntN(5))}
				request.op = []string{"get", "get", "put", "delete", "conditional put"}[random.IntN(5)]
				var reply kvOutput
				var err error
				called := time.Since(started).Nanoseconds()
				switch request.op {
				case "get":
					err = s.View(func(r Reader) error {
						value, _, found, err := r.Get([]byte(request.key))
						reply.value, reply.found = string(value), found
						return err
					})
				case "put":
					err = commitStep(s, step{changes: []change{{key: request.key, value: []byte(request.value)}}})
				case "delete":
					err = commitStep(s, step{changes: []change{{key: request.key, isDelete: true}}})
				default:
					err = commitStep(s, step{changes: []change{{key: request.key, value: []byte(request.value)}}, condition: &valueCondition{key: request.key, value: request.conditionValue}})
					if reply.applied = err == nil; err == errCondition {
						err = nil
					}
				}
				returned := time.Since(started).Nanoseconds()
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				history = append(history, porcupine.Operation{ClientId: client, Input: request, Call: called, Output: reply, Return: returned})
				mu.Unlock()
			}
		}()
	}
	group.Wait()
	close(stop)
	<-stopped
	result := porcupine.CheckOperationsTimeout(porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := map[string][]porcupine.Operation{}
			for _, o := range history {
				key := o.Input.(kvInput).key
				byKey[key] = append(byKey[key], o)
			}
			var parts [][]porcupine.Operation
			for _, part := range byKey {
				parts = append(parts, part)
			}
			return parts
		},
		Init: func() any { return kvState{} },
		Step: func(state, call, result any) (bool, any) {
			held, request, reply := state.(kvState), call.(kvInput), result.(kvOutput)
			switch request.op {
			case "get":
				return reply.found == held.found && (!held.found || reply.value == held.value), held
			case "put":
				return true, kvState{request.value, true}
			case "delete":
				return true, kvState{}
			}
			// A conditional put takes effect only when the key holds the conditionValue value.
			if held.found && held.value == request.conditionValue {
				return reply.applied, kvState{request.value, true}
			}
			return !reply.applied, held
		},
	}, history, 2*time.Minute)
	if result != porcupine.Ok {
		t.Errorf("porcupine's verdict on %d operations is %v", len(history), result)
	}
	t.Logf("%d clients ran %d operations across %d compactions, and porcupine's verdict is %v.", clients, len(history), compactions, result)
}

func TestLinearizable(t *testing.T) {
	s, err := openGuarded(newMemFS(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	linearizable(t, s, 8, 400)
}

func TestLinearizableOnDisk(t *testing.T) {
	s, err := openGuarded(disk{}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	linearizable(t, s, 8, 150)
}
