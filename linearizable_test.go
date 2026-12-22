package main

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// A keyValueInput is one request of the history: a get, a put, a delete, a put or a delete that returns the previous value, or
// a put under the condition that the key is at a version, or with onValue that it holds the value expectedValue.
type keyValueInput struct {
	operation     byte
	key           string
	value         string
	expected      uint64
	onValue       bool
	expectedValue string
}

// A keyValueOutput is what the server answered. applied is false for a refused condition, and previous is the entry
// that a put or a delete that returns the previous value reports.
type keyValueOutput struct {
	found, applied bool
	value          string
	version        uint64
	previous       keyValueState
}

// A keyValueState is the model's state of one key. latest is the version of the key's last change,
// which every later change exceeds.
type keyValueState struct {
	found  bool
	value  string
	latest uint64
}

var keyValueModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, entry := range history {
			key := entry.Input.(keyValueInput).key
			byKey[key] = append(byKey[key], entry)
		}
		var partitions [][]porcupine.Operation
		for _, partition := range byKey {
			partitions = append(partitions, partition)
		}
		return partitions
	},
	Init: func() any { return keyValueState{} },
	Step: func(state, called, answered any) (bool, any) {
		held, c, o := state.(keyValueState), called.(keyValueInput), answered.(keyValueOutput)
		switch c.operation {
		case operationGet:
			return o.found == held.found && (!o.found || o.value == held.value && o.version == held.latest), held
		case operationPut:
			return o.version > held.latest, keyValueState{true, c.value, o.version}
		case operationDelete:
			return o.version > held.latest, keyValueState{false, "", o.version}
		case operationPutReturningPrevious, operationDeleteReturningPrevious:
			if o.previous.found != held.found || o.previous.found && (o.previous.value != held.value || o.previous.latest != held.latest) {
				return false, held
			}
			if c.operation == operationDeleteReturningPrevious {
				return o.version > held.latest, keyValueState{false, "", o.version}
			}
			return o.version > held.latest, keyValueState{true, c.value, o.version}
		}
		if !held.found || c.onValue && held.value != c.expectedValue || !c.onValue && held.latest != c.expected {
			return !o.applied, held
		}
		return o.applied && o.version > held.latest, keyValueState{true, c.value, o.version}
	},
}

func TestConcurrentClientsSeeALinearizableHistory(t *testing.T) {
	const clients, requestsOfEach = 12, 250
	serverTLS, clientTLS := newCertificate(t, t.TempDir())
	for name, tlsConfigurations := range map[string][2]*tls.Config{"TCP": {nil, nil}, "TLS": {serverTLS, clientTLS}} {
		t.Run(name, func(t *testing.T) {
			_, address := startServer(t, tlsConfigurations[0], keepLimits)
			newProject(t, address, tlsConfigurations[1], "one")
			var history []porcupine.Operation
			var recording sync.Mutex
			var running sync.WaitGroup
			start := time.Now()
			for client := range clients {
				c := login(t, address, tlsConfigurations[1], "one", "one password")
				random := rand.New(rand.NewPCG(uint64(client), 7))
				running.Go(func() {
					seen, seenValue := map[string]uint64{}, map[string]string{}
					for i := range requestsOfEach {
						called := keyValueInput{operation: []byte{operationGet, operationPut, operationDelete, operationTransaction, operationTransaction, operationTransaction, operationTransaction, operationPut, operationPutReturningPrevious, operationDeleteReturningPrevious}[random.IntN(10)], key: fmt.Sprint("k", random.IntN(4))}
						var body []byte
						switch called.operation {
						case operationGet:
							body = getRequest(called.key)
						case operationPut:
							called.value = fmt.Sprint(client, "-", i)
							body = putRequest(called.key, called.value)
						case operationPutReturningPrevious:
							called.value = fmt.Sprint(client, "-", i)
							body = putReturningPreviousRequest(called.key, called.value)
						case operationDeleteReturningPrevious:
							body = deleteReturningPreviousRequest(called.key)
						case operationDelete:
							body = deleteRequest(called.key)
						case operationTransaction:
							called.value, called.expected = fmt.Sprint(client, "-", i), seen[called.key]
							required := condition{key: []byte(called.key), version: called.expected}
							if called.onValue = random.IntN(2) == 0; called.onValue {
								called.expectedValue = seenValue[called.key]
								required = condition{key: []byte(called.key), onValue: true, value: []byte(called.expectedValue)}
							}
							body = transactionRequest([]condition{required},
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
						answered := keyValueOutput{applied: reply[0] == statusOK}
						switch {
						case called.operation != operationGet && answered.applied:
							answered.version = f.uint64()
							if called.operation == operationPutReturningPrevious || called.operation == operationDeleteReturningPrevious {
								if answered.previous.found = f.byte() == 1; answered.previous.found {
									answered.previous.latest, answered.previous.value = f.uint64(), string(f.bytes())
								}
							}
						case called.operation == operationGet && f.byte() == 1:
							answered.found, answered.version = true, f.uint64()
							f.byte()
							answered.value = string(f.bytes())
						}
						if answered.version != 0 {
							seen[called.key] = answered.version
						}
						switch {
						case called.operation == operationGet && answered.found:
							seenValue[called.key] = answered.value
						case called.operation == operationPut || called.operation == operationPutReturningPrevious || called.operation == operationTransaction && answered.applied:
							seenValue[called.key] = called.value
						}
						recording.Lock()
						history = append(history, porcupine.Operation{ClientId: client, Input: called, Call: sent, Output: answered, Return: returned})
						recording.Unlock()
					}
				})
			}
			running.Wait()
			// One more client runs alone, so each of its conditions holds. Ten puts under a version and ten under a value
			// make the counts below certain, whatever order the concurrent clients ran in.
			alone, held, previous := login(t, address, tlsConfigurations[1], "one", "one password"), uint64(0), ""
			for i := range 30 {
				step := keyValueInput{operation: operationTransaction, key: "k0", value: fmt.Sprint(clients, "-", i), expected: held, onValue: i%3 == 2, expectedValue: previous}
				required := condition{key: []byte(step.key), version: held}
				if step.onValue {
					required = condition{key: []byte(step.key), onValue: true, value: []byte(previous)}
				}
				body := transactionRequest([]condition{required}, []effect{{operation: effectPut, key: []byte(step.key), value: []byte(step.value)}})
				if i%3 == 0 {
					step.operation, body = operationPut, putRequest(step.key, step.value)
				}
				sent := time.Since(start).Nanoseconds()
				reply, err := alone.call(body)
				returned := time.Since(start).Nanoseconds()
				if err != nil || len(reply) < 9 || reply[0] != statusOK {
					t.Fatalf("the request %q answers %q, %v", body, reply, err)
				}
				held, previous = binary.BigEndian.Uint64(reply[1:]), step.value
				history = append(history, porcupine.Operation{ClientId: clients, Input: step, Call: sent, Output: keyValueOutput{applied: true, version: held}, Return: returned})
			}
			applied, appliedOnValue := 0, 0
			for _, entry := range history {
				if entry.Input.(keyValueInput).operation == operationTransaction && entry.Output.(keyValueOutput).applied {
					applied++
					if entry.Input.(keyValueInput).onValue {
						appliedOnValue++
					}
				}
			}
			if len(history) != clients*requestsOfEach+30 || applied < 20 || appliedOnValue < 10 {
				t.Fatalf("the history holds %d operations, %d applied conditional puts, and %d of them on a value", len(history), applied, appliedOnValue)
			}
			if !porcupine.CheckOperations(keyValueModel, history) {
				t.Fatal("the model refuses the history of the clients")
			}
			// A history with one answer changed must fail, which shows that the model can refuse.
			for i, entry := range history {
				if answered := entry.Output.(keyValueOutput); entry.Input.(keyValueInput).operation == operationGet && answered.found {
					answered.version++
					history[i].Output = answered
					break
				}
			}
			if porcupine.CheckOperations(keyValueModel, history) {
				t.Fatal("the model accepts a history in which a get returns the version after the one that its key holds")
			}
			// Restore the get, and change the previous value of one write that returns it.
			for i, entry := range history {
				if answered := entry.Output.(keyValueOutput); entry.Input.(keyValueInput).operation == operationGet && answered.found {
					answered.version--
					history[i].Output = answered
					break
				}
			}
			returning, changed := 0, false
			for i, entry := range history {
				answered := entry.Output.(keyValueOutput)
				if operation := entry.Input.(keyValueInput).operation; operation == operationPutReturningPrevious || operation == operationDeleteReturningPrevious {
					if returning++; answered.previous.found && !changed {
						answered.previous.value += "x"
						history[i].Output, changed = answered, true
					}
				}
			}
			if returning < 20 || porcupine.CheckOperations(keyValueModel, history) {
				t.Fatalf("the model accepts a history in which a write returns another previous value, and the history holds %d such writes", returning)
			}
		})
	}
}

// A rangeInput is one request of a history over the keys k0 to k7: a get, a put, a delete, a range
// scan, a range delete, a sequence, or a transaction that puts the key value under a range condition at
// since. A range with hasEnd false has no end key.
type rangeInput struct {
	operation  byte
	key, value string
	cursor     string
	end        string
	hasEnd     bool
	flags      byte
	limit      uint32
	since      uint64
}

// endKey returns the end key that a request sends, which is empty for a range without one.
func (c rangeInput) endKey() string {
	if c.hasEnd {
		return c.end
	}
	return ""
}

// A rangeOutput is what the server answered. keys, values, and versions list a scan's entries, deleted and
// last describe a range delete, and version is a get's key version. sequence is the number of any other reply,
// and applied is true for a transaction whose conditions held.
type rangeOutput struct {
	found, more  bool
	value        string
	version      uint64
	keys, values string
	versions     []uint64
	sequence     uint64
	deleted      uint64
	last         string
	applied      bool
}

// A rangeState holds each key of the universe. A key's latest is the sequence number of its last change.
type rangeState [8]keyValueState

// rangeKeys are the universe's keys in order, and keyNumber returns a key's place in it.
var rangeKeys = [8]string{"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"}

func keyNumber(key string) int { return int(key[1] - '0') }

// inRange returns the keys of the state that lie in a range, in the order that the flags ask for and
// after the cursor of flag 4.
func (held rangeState) inRange(c rangeInput, cursor string) (numbers []int) {
	for number, key := range rangeKeys {
		if held[number].found && key >= c.key && (!c.hasEnd || key < c.end) && (c.flags&flagResume == 0 || c.flags&flagReverse == 0 && key > cursor || c.flags&flagReverse != 0 && key < cursor) {
			numbers = append(numbers, number)
		}
	}
	if c.flags&flagReverse != 0 {
		slices.Reverse(numbers)
	}
	return numbers
}

// A rangeModel is the whole store's model with no partition by key, because a range operation reads keys
// that other operations write.
var rangeModel = porcupine.Model{
	Init: func() any { return rangeState{} },
	Step: func(state, called, answered any) (bool, any) {
		held, c, o := state.(rangeState), called.(rangeInput), answered.(rangeOutput)
		newest := uint64(0)
		for _, key := range held {
			newest = max(newest, key.latest)
		}
		switch c.operation {
		case operationGet:
			current := held[keyNumber(c.key)]
			return o.found == current.found && (!o.found || o.value == current.value && o.version == current.latest), held
		case operationPut:
			number := keyNumber(c.key)
			ok := o.sequence > held[number].latest
			held[number] = keyValueState{true, c.value, o.sequence}
			return ok, held
		case operationDelete:
			number := keyNumber(c.key)
			ok := o.sequence > held[number].latest
			held[number] = keyValueState{false, "", o.sequence}
			return ok, held
		case operationSequence:
			return o.sequence >= newest, held
		case operationTransaction:
			changed := false
			for number, key := range rangeKeys {
				changed = changed || key >= c.key && (!c.hasEnd || key < c.end) && held[number].latest > c.since
			}
			if o.applied == changed {
				return false, held
			}
			if !o.applied {
				return true, held
			}
			number := keyNumber(c.value[:2])
			ok := o.sequence > held[number].latest
			held[number] = keyValueState{true, c.value[2:], o.sequence}
			return ok, held
		case operationRangeScan:
			numbers := held.inRange(c, c.cursor)
			shown := numbers[:min(int(c.limit), len(numbers))]
			var keys, values []string
			var versions []uint64
			for _, number := range shown {
				keys, values, versions = append(keys, rangeKeys[number]), append(values, held[number].value), append(versions, held[number].latest)
			}
			return o.keys == strings.Join(keys, " ") && o.more == (len(numbers) > len(shown)) && o.sequence >= newest &&
				(c.flags&flagKeysOnly != 0 || o.values == strings.Join(values, " ")) && slices.Equal(o.versions, versions), held
		}
		numbers := held.inRange(c, "")
		deleted := numbers[:min(int(c.limit), len(numbers))]
		if o.deleted != uint64(len(deleted)) || o.more != (len(numbers) > len(deleted)) || (len(deleted) > 0) != (o.last != "") || len(deleted) > 0 && o.last != rangeKeys[deleted[len(deleted)-1]] {
			return false, held
		}
		for _, number := range deleted {
			held[number] = keyValueState{false, "", o.sequence}
		}
		return len(deleted) == 0 || o.sequence > newest, held
	},
}

// rangeRequest returns a random request of a client and the body that sends it.
func rangeRequest(random *rand.Rand, client, i int) (rangeInput, []byte) {
	called := rangeInput{operation: []byte{operationGet, operationGet, operationPut, operationPut, operationPut, operationDelete, operationRangeScan, operationRangeScan, operationRangeScan, operationRangeDelete}[random.IntN(10)], key: rangeKeys[random.IntN(8)]}
	ends := []string{"k1", "k3", "k5", "k8", "k0"}
	called.end, called.hasEnd = ends[random.IntN(len(ends))], random.IntN(3) > 0
	called.limit = []uint32{1, 2, 3, 100}[random.IntN(4)]
	end := called.endKey()
	switch called.operation {
	case operationGet:
		return called, getRequest(called.key)
	case operationPut:
		called.value = fmt.Sprint(client, "-", i)
		return called, putRequest(called.key, called.value)
	case operationDelete:
		return called, deleteRequest(called.key)
	case operationRangeScan:
		called.flags = []byte{0, flagReverse, flagKeysOnly, flagResume, flagResume | flagReverse}[random.IntN(5)]
		if called.flags&flagResume != 0 {
			called.cursor = rangeKeys[random.IntN(8)]
		}
		return called, rangeScanRequest(called.key, end, called.flags, called.cursor, called.limit)
	}
	return called, rangeDeleteRequest(called.key, end, called.limit)
}

// readRangeAnswer returns the model's view of a reply that the server sent for a request.
func readRangeAnswer(called rangeInput, f *fields) (answered rangeOutput) {
	switch called.operation {
	case operationGet:
		if answered.found = f.byte() == 1; answered.found {
			answered.version = f.uint64()
			f.byte()
			answered.value = string(f.bytes())
		}
	case operationPut, operationDelete, operationSequence, operationTransaction:
		answered.sequence = f.uint64()
	case operationRangeScan:
		answered.sequence, answered.more = f.uint64(), f.byte() == 1
		var keys, values []string
		for count := f.uint32(); count > 0; count-- {
			keys = append(keys, string(f.bytes()))
			answered.versions = append(answered.versions, f.uint64())
			if called.flags&flagKeysOnly == 0 {
				values = append(values, string(f.bytes()))
			}
		}
		answered.keys, answered.values = strings.Join(keys, " "), strings.Join(values, " ")
	default:
		answered.sequence, answered.deleted, answered.more, answered.last = f.uint64(), f.uint64(), f.byte() == 1, string(f.bytes())
	}
	return answered
}

func TestConcurrentRangeOperationsSeeALinearizableHistory(t *testing.T) {
	const clients, requestsOfEach = 12, 250
	_, address := startServer(t, nil, keepLimits)
	newProject(t, address, nil, "one")
	var history []porcupine.Operation
	var recording sync.Mutex
	var running sync.WaitGroup
	start := time.Now()
	for client := range clients {
		c := login(t, address, nil, "one", "one password")
		random := rand.New(rand.NewPCG(uint64(client), 11))
		running.Go(func() {
			for i := range requestsOfEach {
				called, body := rangeRequest(random, client, i)
				sent := time.Since(start).Nanoseconds()
				reply, err := c.call(body)
				returned := time.Since(start).Nanoseconds()
				if err != nil || len(reply) == 0 || reply[0] != statusOK {
					t.Errorf("the request %q answers %q, %v", body, reply, err)
					return
				}
				answered := readRangeAnswer(called, &fields{rest: reply[1:], whole: true})
				recording.Lock()
				history = append(history, porcupine.Operation{ClientId: client, Input: called, Call: sent, Output: answered, Return: returned})
				recording.Unlock()
			}
		})
	}
	running.Wait()
	counts := map[byte]int{}
	for _, entry := range history {
		counts[entry.Input.(rangeInput).operation]++
	}
	if len(history) != clients*requestsOfEach || counts[operationRangeScan] < 20 || counts[operationRangeDelete] < 10 {
		t.Fatalf("the history holds %d operations, %d range scans, and %d range deletes", len(history), counts[operationRangeScan], counts[operationRangeDelete])
	}
	if result := porcupine.CheckOperationsTimeout(rangeModel, history, 2*time.Minute); result != porcupine.Ok {
		t.Fatalf("the model's verdict on the history of the clients is %v", result)
	}
	// A history in which one scan lists a key that the test added must fail, which shows that the model can refuse.
	for i, entry := range history {
		if answered := entry.Output.(rangeOutput); entry.Input.(rangeInput).operation == operationRangeScan && answered.keys != "" {
			answered.keys += " k9"
			history[i].Output = answered
			break
		}
	}
	if porcupine.CheckOperationsTimeout(rangeModel, history, 2*time.Minute) == porcupine.Ok {
		t.Fatal("the model accepts a history in which a scan lists a key that only the test added")
	}
}

// A scanResult is what one scan of a project on the follower returned: each key with its value and version.
type scanResult map[string][2]string

// TestAFollowerReadsPrefixesOfThePrimarysHistory has writers commit on the primary while readers scan a
// follower. Each scan must equal the project's state after the commits up to its highest version, and the
// highest version of the scans of one connection must never fall.
func TestAFollowerReadsPrefixesOfThePrimarysHistory(t *testing.T) {
	const writers, putsOfEach, readers = 6, 150, 3
	_, address := startPrimary(t, nil, keepLimits)
	newProject(t, address, nil, "one")
	running := startFollower(t, t.TempDir(), address, "")
	// The first commit holds the project's credential, which the readers' logins need.
	running.waitFor(t, 1)
	type put struct {
		key, value string
		version    uint64
	}
	var history []put
	var recording sync.Mutex
	var writing, reading sync.WaitGroup
	for client := range writers {
		c := login(t, address, nil, "one", "one password")
		writing.Go(func() {
			for i := range putsOfEach {
				key, value := fmt.Sprint("k", (client+i)%5), fmt.Sprint(client, "-", i)
				f := c.must(t, statusOK, putRequest(key, value))
				recording.Lock()
				history = append(history, put{key, value, f.uint64()})
				recording.Unlock()
			}
		})
	}
	var scanResults []scanResult
	finished := make(chan struct{})
	for range readers {
		c := login(t, running.address, nil, "one", "one password")
		reading.Go(func() {
			highest := uint64(0)
			for {
				listed := c.must(t, statusOK, scanRequest("", 0, "", everything))
				listed.byte()
				taken := scanResult{}
				mostRecent := uint64(0)
				for count := listed.uint32(); count > 0; count-- {
					key, version := string(listed.bytes()), listed.uint64()
					taken[key] = [2]string{string(listed.bytes()), fmt.Sprint(version)}
					mostRecent = max(mostRecent, version)
				}
				if mostRecent < highest {
					t.Errorf("a scan of the follower's highest version %d follows one of %d on the same connection", mostRecent, highest)
					return
				}
				highest = mostRecent
				recording.Lock()
				scanResults = append(scanResults, taken)
				recording.Unlock()
				select {
				case <-finished:
					return
				default:
				}
			}
		})
	}
	writing.Wait()
	slices.SortFunc(history, func(a, b put) int { return int(a.version) - int(b.version) })
	running.waitFor(t, history[len(history)-1].version)
	close(finished)
	reading.Wait()
	// stateAt is the project's state after the commits up to a version.
	stateAt := func(version uint64) scanResult {
		state := scanResult{}
		for _, committed := range history {
			if committed.version <= version {
				state[committed.key] = [2]string{committed.value, fmt.Sprint(committed.version)}
			}
		}
		return state
	}
	distinct := map[string]bool{}
	for _, taken := range scanResults {
		mostRecent := uint64(0)
		for _, held := range taken {
			version, _ := strconv.ParseUint(held[1], 10, 64)
			mostRecent = max(mostRecent, version)
		}
		if expected := stateAt(mostRecent); !maps.Equal(taken, expected) {
			t.Fatalf("a scan of the follower returned %v, and the primary's state at its highest version %d is %v", taken, mostRecent, expected)
		}
		distinct[fmt.Sprint(mostRecent)] = true
	}
	if len(distinct) < 10 {
		t.Fatalf("the scans saw %d states of the primary, which is too few to show that they are prefixes", len(distinct))
	}
	t.Logf("%d scans of the follower saw %d different states, and each was a prefix of the primary's history.", len(scanResults), len(distinct))
}

// TestConcurrentRangeConditionsSeeALinearizableHistory adds the sequence operation and a transaction under a range
// condition to the range operations. Each condition names the sequence number that its client's preceding
// sequence request or range scan returned, so the model decides it from each key's last change.
func TestConcurrentRangeConditionsSeeALinearizableHistory(t *testing.T) {
	const clients, requestsOfEach = 8, 250
	_, address := startServer(t, nil, keepLimits)
	newProject(t, address, nil, "one")
	var history []porcupine.Operation
	var recording sync.Mutex
	var running sync.WaitGroup
	start := time.Now()
	for client := range clients {
		c := login(t, address, nil, "one", "one password")
		random := rand.New(rand.NewPCG(uint64(client), 13))
		running.Go(func() {
			var read uint64
			for i := range requestsOfEach {
				called, body := rangeRequest(random, client, i)
				if random.IntN(3) == 0 {
					called = rangeInput{operation: operationSequence}
					body = []byte{operationSequence}
				} else if called.operation == operationGet && read > 0 {
					called.operation, called.since = operationTransaction, read
					called.value = fmt.Sprint(rangeKeys[random.IntN(8)], client, "-", i)
					body = transactionRequest([]condition{{key: []byte(called.key), end: []byte(called.endKey()), onRange: true, since: read}},
						[]effect{{operation: effectPut, key: []byte(called.value[:2]), value: []byte(called.value[2:])}})
				}
				sent := time.Since(start).Nanoseconds()
				reply, err := c.call(body)
				returned := time.Since(start).Nanoseconds()
				if err != nil || len(reply) == 0 || reply[0] > statusRefused {
					t.Errorf("the request %q answers %q, %v", body, reply, err)
					return
				}
				answered := readRangeAnswer(called, &fields{rest: reply[1:], whole: true})
				answered.applied = reply[0] == statusOK
				if called.operation == operationSequence || called.operation == operationRangeScan {
					read = max(read, answered.sequence)
				}
				recording.Lock()
				history = append(history, porcupine.Operation{ClientId: client, Input: called, Call: sent, Output: answered, Return: returned})
				recording.Unlock()
			}
		})
	}
	running.Wait()
	applied, refused := 0, 0
	for _, entry := range history {
		if entry.Input.(rangeInput).operation == operationTransaction {
			if entry.Output.(rangeOutput).applied {
				applied++
			} else {
				refused++
			}
		}
	}
	if len(history) != clients*requestsOfEach || applied < 10 || refused < 10 {
		t.Fatalf("the history holds %d operations, %d applied conditions, and %d refused", len(history), applied, refused)
	}
	if result := porcupine.CheckOperationsTimeout(rangeModel, history, 2*time.Minute); result != porcupine.Ok {
		t.Fatalf("the model's verdict on the history of the clients is %v", result)
	}
	// A history in which one condition's answer is the opposite must fail, which shows that the model can refuse.
	for i, entry := range history {
		if answered := entry.Output.(rangeOutput); entry.Input.(rangeInput).operation == operationTransaction && !answered.applied {
			answered.applied = true
			history[i].Output = answered
			break
		}
	}
	if porcupine.CheckOperationsTimeout(rangeModel, history, 2*time.Minute) == porcupine.Ok {
		t.Fatal("the model accepts a history in which a refused range condition applied")
	}
}
