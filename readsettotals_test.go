package main

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"time"
)

func checkTotals(values map[string]string) error {
	sum, accounts, counted := 0, 0, -1
	for key, text := range values {
		value, err := strconv.Atoi(text)
		if err != nil || value < 0 {
			return fmt.Errorf("%s holds %q", key, text)
		}
		if key == accountKey(accountCount) {
			counted = value
		} else {
			sum, accounts = sum+value, accounts+1
		}
	}
	if sum != openedAccounts*initialBalance || accounts != counted {
		return fmt.Errorf("the balances hold %d in %d accounts, and n holds %d", sum, accounts, counted)
	}
	return nil
}

// TestConcurrentTransfersKeepTheSum requires the invariants at every committed read-only transaction and at the end.
func TestConcurrentTransfersKeepTheSum(t *testing.T) {
	const clients, writesOfEach = 16, 25
	_, address := startServer(t, nil, keepLimits)
	setup := newProject(t, address, nil, "one")
	for account := range openedAccounts {
		setup.must(t, statusOK, putRequest(accountKey(account), fmt.Sprint(initialBalance)))
	}
	setup.must(t, statusOK, putRequest(accountKey(accountCount), fmt.Sprint(openedAccounts)))
	var mutex sync.Mutex
	applied, refused, readOnlyTransactions := map[int]int{}, 0, 0
	var running sync.WaitGroup
	started := time.Now()
	for clientNumber := range clients {
		client := &transactionClient{t: t, c: login(t, address, nil, "one", "one password"), random: rand.New(rand.NewPCG(uint64(clientNumber), 3)), started: started}
		running.Go(func() {
			for written := 0; written < writesOfEach; {
				transactionType := client.random.IntN(transactionTypes)
				done, ok := client.run(transactionType)
				if !ok {
					return
				}
				mutex.Lock()
				switch {
				case !done.applied:
					refused++
				case len(done.writes) > 0:
					written++
					applied[transactionType]++
				case transactionType == readAllByPoints:
					readOnlyTransactions++
					values := map[string]string{}
					for _, observed := range done.reads {
						if observed.found {
							values[accountKey(observed.account)] = observed.value
						}
					}
					if err := checkTotals(values); err != nil {
						t.Errorf("a committed read-only transaction: %v", err)
					}
				}
				mutex.Unlock()
			}
		})
	}
	running.Wait()
	// A read-only transaction that runs alone always commits, so the check below holds whatever the clients did.
	alone := &transactionClient{t: t, c: login(t, address, nil, "one", "one password"), random: rand.New(rand.NewPCG(clients, 3)), started: started}
	if done, ok := alone.run(readAllByPoints); !ok || !done.applied {
		t.Fatal("a read-only transaction with no other client running was refused")
	}
	readOnlyTransactions++
	values := map[string]string{}
	listed := setup.scan(t, "", 0, "", everything)
	for i, key := range listed.keys {
		values[key] = listed.values[i]
	}
	if err := checkTotals(values); err != nil {
		t.Fatal(err)
	}
	if applied[transferByPoints] == 0 || applied[transferByRange] == 0 || applied[openOrClose] == 0 || readOnlyTransactions == 0 || refused == 0 {
		t.Fatalf("the clients applied %v transactions with writes and %d read-only transactions, and %d were refused", applied, readOnlyTransactions, refused)
	}
	t.Logf("The clients applied %v transactions with writes, committed %d read-only transactions, and met %d refusals.", applied, readOnlyTransactions, refused)
}
