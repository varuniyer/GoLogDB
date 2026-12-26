package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"GoLogDB/caps"
	"GoLogDB/client"
)

func inRange(key, start, end string) bool { return start <= key && (end == "" || key < end) }

type stubValue struct {
	value   []byte
	version uint64
}

// A stubServer holds one project's store in memory, with sequence numbers, versions, and a table of deleted keys,
// and answers the requests that a read set sends. Every request runs under one lock, so each reply reads one state.
// Its sequence is the last write's number, and a range condition below its minimum fails.
type stubServer struct {
	address           string
	lock              sync.Mutex
	values            map[string]stubValue
	deleted           map[string]uint64
	sequence, minimum uint64
	transactions      [][]string
	pageSize          uint32
}

func startStubServer(t *testing.T) *stubServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	stub := &stubServer{address: listener.Addr().String(), values: map[string]stubValue{}, deleted: map[string]uint64{}, pageSize: 1000}
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go stub.serve(connection)
		}
	}()
	return stub
}

// serve answers the login of one connection with OK and then each request.
func (stub *stubServer) serve(connection net.Conn) {
	defer connection.Close()
	reader := bufio.NewReader(connection)
	for first := true; ; first = false {
		var header [4]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(header[:]))
		if _, err := io.ReadFull(reader, body); err != nil {
			return
		}
		reply := []byte{statusOK}
		if !first {
			decoded, _ := decodeRequest(body)
			stub.lock.Lock()
			reply = stub.answer(decoded)
			stub.lock.Unlock()
		}
		if _, err := connection.Write(appendBytes(nil, reply)); err != nil {
			return
		}
	}
}

// snapshot returns the sequence number and the transactions' conditions so far.
func (stub *stubServer) snapshot() (uint64, [][]string) {
	stub.lock.Lock()
	defer stub.lock.Unlock()
	return stub.sequence, slices.Clone(stub.transactions)
}

func (stub *stubServer) lastTransaction() []string {
	_, transactions := stub.snapshot()
	return transactions[len(transactions)-1]
}

func (stub *stubServer) set(change func()) {
	stub.lock.Lock()
	defer stub.lock.Unlock()
	change()
}

// write puts the value, or deletes the key for a nil value, at the present sequence number.
func (stub *stubServer) write(key string, value []byte) {
	if value != nil {
		stub.values[key] = stubValue{value, stub.sequence}
	} else if _, held := stub.values[key]; held {
		delete(stub.values, key)
		stub.deleted[key] = stub.sequence
	}
}

func (stub *stubServer) changedSince(start, end string, since uint64) bool {
	if since < stub.minimum {
		return true
	}
	for key, held := range stub.values {
		if held.version > since && inRange(key, start, end) {
			return true
		}
	}
	for key, sequence := range stub.deleted {
		if sequence > since && inRange(key, start, end) {
			return true
		}
	}
	return false
}

// keys returns the keys that match, in order.
func (stub *stubServer) keys(match func(string) bool) []string {
	var matching []string
	for _, key := range slices.Sorted(maps.Keys(stub.values)) {
		if match(key) {
			matching = append(matching, key)
		}
	}
	return matching
}

func (stub *stubServer) transaction(sent request) []byte {
	var recorded []string
	held, ranges := true, 0
	future, unchanged := false, true
	for _, required := range sent.conditions {
		switch {
		case required.onRange:
			ranges++
			recorded = append(recorded, fmt.Sprintf("range %s %s %d", required.key, required.end, required.since))
			future = future || required.since > stub.sequence
			unchanged = unchanged && !stub.changedSince(string(required.key), string(required.end), required.since)
		case required.absent:
			recorded = append(recorded, fmt.Sprintf("absent %s", required.key))
			_, present := stub.values[string(required.key)]
			held = held && !present
		default:
			recorded = append(recorded, fmt.Sprintf("version %s %d", required.key, required.version))
			current, present := stub.values[string(required.key)]
			held = held && present && current.version == required.version
		}
	}
	if ranges > caps.RangeConditions || len(sent.conditions)-ranges > caps.KeyConditions {
		return append([]byte{statusInvalid}, "Too many conditions."...)
	}
	stub.transactions = append(stub.transactions, recorded)
	if future {
		return append([]byte{statusInvalid}, "The sequence is in the future."...)
	}
	if !held || !unchanged {
		return []byte{statusRefused}
	}
	if len(sent.effects) == 0 {
		return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64([]byte{statusOK}, stub.sequence+1), 0)
	}
	stub.sequence++
	var sums []int64
	for _, change := range sent.effects {
		key := string(change.key)
		switch change.operation {
		case effectPut:
			stub.write(key, append([]byte{}, change.value...))
		case effectDelete:
			stub.write(key, nil)
		case effectAdd:
			current, _ := strconv.ParseInt(string(stub.values[key].value), 10, 64)
			sums = append(sums, current+change.amount)
			stub.write(key, strconv.AppendInt(nil, current+change.amount, 10))
		}
	}
	reply := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64([]byte{statusOK}, stub.sequence), uint32(len(sums)))
	for _, sum := range sums {
		reply = binary.BigEndian.AppendUint64(reply, uint64(sum))
	}
	return reply
}

func (stub *stubServer) scan(sent request) []byte {
	keys := stub.keys(func(key string) bool { return inRange(key, string(sent.key), string(sent.end)) })
	backwards := sent.flags&flagReverse != 0
	if backwards {
		slices.Reverse(keys)
	}
	if sent.flags&flagResume != 0 {
		keys = slices.DeleteFunc(keys, func(key string) bool {
			if backwards {
				return key >= string(sent.after)
			}
			return key <= string(sent.after)
		})
	}
	page := keys[:min(len(keys), int(min(sent.limit, stub.pageSize)))]
	reply := append(binary.BigEndian.AppendUint64([]byte{statusOK}, stub.sequence), asByte(len(page) < len(keys)))
	reply = binary.BigEndian.AppendUint32(reply, uint32(len(page)))
	for _, key := range page {
		reply = binary.BigEndian.AppendUint64(appendBytes(reply, []byte(key)), stub.values[key].version)
		if sent.flags&flagKeysOnly == 0 {
			reply = appendBytes(reply, stub.values[key].value)
		}
	}
	return reply
}

func (stub *stubServer) count(sent request) []byte {
	keys := stub.keys(func(key string) bool { return strings.HasPrefix(key, string(sent.key)) })
	if sent.grouping == groupingNone {
		return binary.BigEndian.AppendUint64([]byte{statusOK}, uint64(len(keys)))
	}
	counts := map[string]uint64{}
	for _, key := range keys {
		group := key
		if sent.grouping == groupingByLength {
			group = key[:min(len(key), int(sent.parameter))]
		} else if found := strings.IndexByte(key[len(sent.key):], byte(sent.parameter)); found >= 0 {
			group = key[:len(sent.key)+found+1]
		}
		counts[group]++
	}
	reply := binary.BigEndian.AppendUint32([]byte{statusOK}, uint32(len(counts)))
	for _, group := range slices.Sorted(maps.Keys(counts)) {
		reply = binary.BigEndian.AppendUint64(appendBytes(reply, []byte(group)), counts[group])
	}
	return reply
}

func (stub *stubServer) answer(sent request) []byte {
	switch sent.operation {
	case operationGet:
		held, present := stub.values[string(sent.key)]
		if !present {
			return []byte{statusOK, 0}
		}
		reply := binary.BigEndian.AppendUint64([]byte{statusOK, 1}, held.version)
		if sent.flags&flagKeysOnly != 0 {
			return reply
		}
		if sent.version == held.version {
			return append(reply, 0)
		}
		return appendBytes(append(reply, 1), held.value)
	case operationMultiGet:
		reply := binary.BigEndian.AppendUint32([]byte{statusOK, 0}, uint32(len(sent.keys)))
		for _, key := range sent.keys {
			held, present := stub.values[string(key)]
			reply = append(reply, asByte(present))
			if present {
				reply = appendBytes(binary.BigEndian.AppendUint64(reply, held.version), held.value)
			}
		}
		return reply
	case operationCount:
		return stub.count(sent)
	case operationPut, operationDelete:
		_, present := stub.values[string(sent.key)]
		if sent.operation == operationPut {
			stub.sequence++
			stub.write(string(sent.key), append([]byte{}, sent.value...))
		} else if present {
			stub.sequence++
			stub.write(string(sent.key), nil)
		}
		return binary.BigEndian.AppendUint64([]byte{statusOK}, stub.sequence)
	case operationTransaction:
		return stub.transaction(sent)
	case operationRangeScan:
		return stub.scan(sent)
	case operationSequence:
		return binary.BigEndian.AppendUint64([]byte{statusOK}, stub.sequence)
	}
	return []byte{statusOK}
}

// A stubFixture is a stub server with the client that reads it.
type stubFixture struct {
	t    *testing.T
	dial dialer
	stub *stubServer
}

func (fixture stubFixture) login() clientUnderTest {
	fixture.t.Helper()
	return mustDial(fixture.t, fixture.dial, fixture.stub.address, "", "project", "password")
}

func forEachStubFixture(t *testing.T, scenario func(t *testing.T, fixture stubFixture)) {
	forEachClient(t, func(t *testing.T, dial dialer) { scenario(t, stubFixture{t, dial, startStubServer(t)}) })
}

// commitAfter commits a read set that holds a write once read has run.
func commitAfter(t *testing.T, connection clientUnderTest, read func(readSetUnderTest)) error {
	t.Helper()
	readSet := connection.readSet(t)
	read(readSet)
	readSet.Put([]byte("out"), []byte{})
	return readSet.Commit(false)
}

func expectRefused(t *testing.T, err error, refused bool) {
	t.Helper()
	if errors.Is(err, client.ErrReadSetChanged) != refused || !refused && err != nil {
		t.Fatalf("the commit answered %v, and the test expects a refusal: %v", err, refused)
	}
}

// checkEveryKindOfChangeRefuses checks that a scan, a count, and a grouped count each refuse after an insert into
// the range, a re-put, and a delete, and accept after a write outside the range. Both clients are one project.
func checkEveryKindOfChangeRefuses(t *testing.T, one, other clientUnderTest) {
	t.Helper()
	reads := map[string]func(readSetUnderTest){
		"scan":  func(readSet readSetUnderTest) { drain(t, readSet, prefixScan("k", client.ScanOptions{})) },
		"count": func(readSet readSetUnderTest) { must(readSet.Count([]byte("k")))(t) },
		"count by delimiter": func(readSet readSetUnderTest) {
			must(readSet.CountByDelimiter([]byte("k"), 1))(t)
		},
	}
	changes := map[string]func(){
		"insert into the range": func() { must(other.Put([]byte("k15"), []byte{}))(t) },
		"re-put":                func() { must(other.Put([]byte("k1"), []byte("new")))(t) },
		"delete":                func() { must(other.Delete([]byte("k2")))(t) },
	}
	for changeName, change := range changes {
		for readName, read := range reads {
			must(other.Delete([]byte("k15")))(t)
			putEach(t, other, []byte{}, "k1", "k2")
			err := commitAfter(t, one, func(readSet readSetUnderTest) {
				read(readSet)
				change()
			})
			if !errors.Is(err, client.ErrReadSetChanged) {
				t.Fatalf("the %s after the %s committed with %v", readName, changeName, err)
			}
		}
	}
	expectRefused(t, commitAfter(t, one, func(readSet readSetUnderTest) {
		reads["scan"](readSet)
		must(other.Put([]byte("elsewhere"), []byte{}))(t)
	}), false)
}

// checkTheRetryLoop checks that a function whose first two calls meet a change commits on its third call, and that
// two attempts end with ErrReadSetChanged. Both clients are one project.
func checkTheRetryLoop(t *testing.T, one, other clientUnderTest) {
	t.Helper()
	counter := []byte("counter")
	must(one.Put(counter, []byte("0")))(t)
	calls := 0
	increment := func(readSet readSetUnderTest) error {
		calls++
		entry, _, err := readSet.Get(counter)
		if err != nil {
			return err
		}
		if calls < 3 {
			must(other.Put(counter, entry.Value))(t)
		}
		number, err := strconv.Atoi(string(entry.Value))
		readSet.Put(counter, strconv.AppendInt(nil, int64(number+1), 10))
		return err
	}
	expectEqual(t, one.run(t, 5, increment), nil)
	expectEqual(t, calls, 3)
	calls = 0
	expectRefused(t, one.run(t, 2, increment), true)
	expectEqual(t, calls, 2)
	if err := one.run(t, 0, increment); err == nil || !strings.Contains(err.Error(), "attempts is at least 1") {
		t.Fatalf("a run of 0 attempts answered %v", err)
	}
}

func TestClientsEachReadRecordsItsCondition(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one, other := fixture.login(), fixture.login()
		putEach(t, one, []byte{}, "a", "p/1", "p/2", "s/1", "s/2", "s/3")
		start, _ := fixture.stub.snapshot()
		expectRefused(t, commitAfter(t, one, func(readSet readSetUnderTest) {
			_, found, err := readSet.Get([]byte("a"))
			expectEqual(t, []any{found, err}, []any{true, nil})
			_, found, err = readSet.Get([]byte("absent"))
			expectEqual(t, []any{found, err}, []any{false, nil})
			expectEqual(t, len(must(readSet.MultiGet([][]byte{[]byte("p/1"), []byte("absent 2")}))(t)), 2)
			expectEqual(t, must(readSet.Count([]byte("p/")))(t), uint64(2))
			expectEqual(t, must(readSet.CountByLength([]byte("s/"), 3))(t),
				[]client.Group{{Key: []byte("s/1"), Count: 1}, {Key: []byte("s/2"), Count: 1}, {Key: []byte("s/3"), Count: 1}})
			expectEqual(t, len(drain(t, readSet, prefixScan("s/", client.ScanOptions{}))), 3)
			expectKeys(t, drain(t, readSet, rangeScan("s/2", "t", client.ScanOptions{Limit: new(uint32(1))})), "s/2")
			sequence, _ := readSet.ReadSequence()
			expectEqual(t, sequence, start)
		}), false)
		versionOfA, _, err := other.Version([]byte("a"))
		expectEqual(t, err, nil)
		versionOfP, _, err := one.Version([]byte("p/1"))
		expectEqual(t, err, nil)
		expectEqual(t, fixture.stub.lastTransaction(), []string{
			fmt.Sprint("version a ", versionOfA), "absent absent", fmt.Sprint("version p/1 ", versionOfP), "absent absent 2",
			fmt.Sprint("range p/ p0 ", start), fmt.Sprint("range s/ s0 ", start), fmt.Sprint("range s/2 s/2\x00 ", start),
		})
	})
}

func TestClientsAScanThatStopsRecordsWhatItTook(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one := fixture.login()
		putEach(t, one, []byte{}, "k0", "k1", "k2", "k3", "k4", "k5")
		sequence, _ := fixture.stub.snapshot()
		expectRefused(t, commitAfter(t, one, func(readSet readSetUnderTest) {
			drain(t, readSet, rangeScan("k1", "k5", client.ScanOptions{Reverse: true, Limit: new(uint32(2))}))
			must(readSet.open(t, prefixScan("k", client.ScanOptions{KeysOnly: true}))(1))(t)
			readSet.open(t, prefixScan("never read", client.ScanOptions{}))
			drain(t, readSet, rangeScan("k0", "k5", client.ScanOptions{}))
		}), false)
		expectEqual(t, fixture.stub.lastTransaction(), []string{
			fmt.Sprint("range k3 k5 ", sequence), fmt.Sprint("range k k0\x00 ", sequence), fmt.Sprint("range k0 k5 ", sequence),
		})
	})
}

func TestClientsAReadOfAWrittenKeyRecordsNothing(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one := fixture.login()
		k, gone, counter := []byte("k"), []byte("gone"), []byte("counter")
		readSet := one.readSet(t)
		readSet.Put(k, []byte("v"))
		written := client.Entry{Key: k, Value: []byte("v"), HasValue: true}
		entry, _, err := readSet.Get(k)
		expectEqual(t, []any{entry, err}, []any{written, nil})
		version, found, err := readSet.Version(k)
		expectEqual(t, []any{version, found, err}, []any{uint64(0), true, nil})
		readSet.Delete(gone)
		_, found, err = readSet.Get(gone)
		expectEqual(t, []any{found, err}, []any{false, nil})
		expectEqual(t, must(readSet.MultiGet([][]byte{k, gone}))(t), []*client.Entry{&written, nil})
		readSet.Add(counter, 1)
		if _, _, err := readSet.Get(counter); err == nil {
			t.Fatal("a read of a key with a held add passed")
		}
		expectEqual(t, readSet.Commit(false), nil)
		expectEqual(t, len(fixture.stub.lastTransaction()), 0)
		sequence, _ := fixture.stub.snapshot()
		entry, _, err = one.Get(k)
		expectEqual(t, []any{entry, err}, []any{client.Entry{Key: k, Value: []byte("v"), Version: sequence, HasValue: true}, nil})
		entry, _, err = one.Get(counter)
		expectEqual(t, []any{entry, err}, []any{client.Entry{Key: counter, Value: []byte("1"), Version: sequence, HasValue: true}, nil})
	})
}

func TestClientsCommitSendsOnlyWhatACheckNeeds(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one, other := fixture.login(), fixture.login()
		k := []byte("k")
		must(one.Put(k, []byte{}))(t)
		reading := func() readSetUnderTest {
			readSet := one.readSet(t)
			_, _, err := readSet.Get(k)
			expectEqual(t, err, nil)
			return readSet
		}
		sent := func() int {
			_, transactions := fixture.stub.snapshot()
			return len(transactions)
		}
		expectEqual(t, reading().Commit(false), nil)
		expectEqual(t, sent(), 0)
		must(other.Put(k, []byte("changed")))(t)
		readSet := reading()
		expectEqual(t, readSet.Commit(true), nil)
		sequence, _ := fixture.stub.snapshot()
		result, applied := readSet.Result()
		expectEqual(t, []any{result.Sequence, len(result.Sums), applied}, []any{sequence + 1, 0, true})
		expectEqual(t, sent(), 1)
		readSet = reading()
		must(other.Put(k, []byte("again")))(t)
		expectRefused(t, readSet.Commit(true), true)
		if err := readSet.Commit(false); err == nil {
			t.Fatal("a second commit passed")
		}
	})
}

func TestClientsEveryKindOfChangeRefuses(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		checkEveryKindOfChangeRefuses(t, fixture.login(), fixture.login())
	})
}

func TestClientsASequenceBelowTheMinimumRefuses(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one := fixture.login()
		must(one.Put([]byte("k"), []byte{}))(t)
		expectRefused(t, commitAfter(t, one, func(readSet readSetUnderTest) {
			must(readSet.Count([]byte("k")))(t)
			fixture.stub.set(func() { fixture.stub.minimum = fixture.stub.sequence + 1 })
		}), true)
	})
}

func TestClientsAKeyThatChangesBetweenTwoReadsStopsTheReadSet(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one, other := fixture.login(), fixture.login()
		k := []byte("k")
		must(one.Put(k, []byte{}))(t)
		readSet := one.readSet(t)
		_, _, err := readSet.Get(k)
		expectEqual(t, err, nil)
		must(other.Put(k, []byte("changed")))(t)
		_, _, err = readSet.Get(k)
		expectRefused(t, err, true)
	})
}

func TestClientsPagedScansRecordTheFirstPagesSequence(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one, other := fixture.login(), fixture.login()
		putEach(t, one, []byte{}, "k0", "k1", "k2", "k3", "k4")
		fixture.stub.set(func() { fixture.stub.pageSize = 2 })
		first, _ := fixture.stub.snapshot()
		expectRefused(t, commitAfter(t, one, func(readSet readSetUnderTest) {
			entries := readSet.open(t, prefixScan("k", client.ScanOptions{}))
			must(entries(1))(t)
			must(other.Put([]byte("z"), []byte{}))(t)
			expectEqual(t, len(must(entries(0))(t)), 4)
			sequence, _ := readSet.ReadSequence()
			expectEqual(t, sequence, first)
		}), false)
		expectEqual(t, fixture.stub.lastTransaction(), []string{fmt.Sprint("range k l ", first)})
	})
}

func TestClientsReadSetLimits(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one := fixture.login()
		counting := func(ranges int) error {
			return commitAfter(t, one, func(readSet readSetUnderTest) {
				for number := range ranges {
					must(readSet.Count([]byte(strconv.Itoa(number))))(t)
				}
			})
		}
		expectEqual(t, counting(caps.RangeConditions), nil)
		expectEqual(t, len(fixture.stub.lastTransaction()), 16)
		if err := counting(caps.RangeConditions + 1); err == nil || !strings.Contains(err.Error(), "17 ranges") {
			t.Fatalf("17 ranges answered %v", err)
		}
		keys := make([][]byte, caps.KeyConditions+1)
		for number := range keys {
			keys[number] = []byte("k" + strconv.Itoa(number))
		}
		getting := func(keys [][]byte) error {
			return commitAfter(t, one, func(readSet readSetUnderTest) { must(readSet.MultiGet(keys))(t) })
		}
		expectEqual(t, getting(keys[:caps.KeyConditions]), nil)
		expectEqual(t, len(fixture.stub.lastTransaction()), 10_000)
		_, before := fixture.stub.snapshot()
		if err := getting(keys); err == nil || !strings.Contains(err.Error(), "10001 keys") {
			t.Fatalf("10001 keys answered %v", err)
		}
		_, after := fixture.stub.snapshot()
		expectEqual(t, len(after), len(before))
		_, _, err := one.Transaction(slices.Repeat([]client.Condition{client.RangeCondition{}}, 17), nil)
		expectStatus(t, err, statusInvalid)
	})
}

func TestClientsTheRetryLoop(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		one := fixture.login()
		checkTheRetryLoop(t, one, fixture.login())
		sequence, before := fixture.stub.snapshot()
		entry, _, err := one.Get([]byte("counter"))
		expectEqual(t, []any{entry, err}, []any{client.Entry{Key: []byte("counter"), Value: []byte("1"), Version: sequence, HasValue: true}, nil})
		failure := errors.New("the function failed")
		err = one.run(t, 3, func(readSet readSetUnderTest) error {
			readSet.Put([]byte("never"), []byte{})
			return failure
		})
		expectEqual(t, errors.Is(err, failure), true)
		_, after := fixture.stub.snapshot()
		expectEqual(t, len(after), len(before))
		_, found, err := one.Get([]byte("never"))
		expectEqual(t, []any{found, err}, []any{false, nil})
	})
}

// A sequentialModel is a model of the store whose log of changes decides which reads a later write invalidates.
type sequentialModel struct {
	versions map[string]uint64
	sequence uint64
	log      []struct {
		sequence uint64
		key      string
	}
}

func (model *sequentialModel) write(key string, deletion bool) {
	if _, held := model.versions[key]; deletion && !held {
		return
	}
	model.sequence++
	if deletion {
		delete(model.versions, key)
	} else {
		model.versions[key] = model.sequence
	}
	model.log = append(model.log, struct {
		sequence uint64
		key      string
	}{model.sequence, key})
}

func (model *sequentialModel) changedSince(since uint64, seen func(string) bool) bool {
	for _, change := range model.log {
		if change.sequence > since && seen(change.key) {
			return true
		}
	}
	return false
}

func TestClientsAgainstASequentialModel(t *testing.T) {
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		generator := rand.New(rand.NewPCG(2026, 0))
		one, other := fixture.login(), fixture.login()
		model := &sequentialModel{versions: map[string]uint64{}}
		universe := numbered(12)
		writeByOtherClient := func() {
			for range generator.IntN(3) {
				key := universe[generator.IntN(len(universe))]
				deletion := generator.IntN(2) == 0
				if deletion {
					must(other.Delete([]byte(key)))(t)
				} else {
					must(other.Put([]byte(key), []byte("v")))(t)
				}
				model.write(key, deletion)
			}
		}
		outcomes := map[bool]int{}
		for range 200 {
			writeByOtherClient()
			// Each read adds a function that says whether a later write invalidated it.
			var reads []func() bool
			unread := slices.Clone(universe)
			err := commitAfter(t, one, func(readSet readSetUnderTest) {
				for range 1 + generator.IntN(4) {
					choice := generator.IntN(4)
					start := universe[generator.IntN(len(universe))]
					end := ""
					if index := generator.IntN(len(universe) + 1); index < len(universe) {
						end = universe[index]
					}
					since := model.sequence
					switch {
					case choice == 0 && len(unread) > 0:
						index := generator.IntN(len(unread))
						key := unread[index]
						unread = slices.Delete(unread, index, index+1)
						entry, _, err := readSet.Get([]byte(key))
						expectEqual(t, err, nil)
						reads = append(reads, func() bool { return model.versions[key] != entry.Version })
					case choice == 1:
						prefix := start[:2]
						must(readSet.Count([]byte(prefix)))(t)
						reads = append(reads, func() bool {
							return model.changedSince(since, func(key string) bool { return strings.HasPrefix(key, prefix) })
						})
					default:
						limit := []*uint32{nil, new(uint32(1)), new(uint32(3))}[generator.IntN(3)]
						backwards := generator.IntN(2) == 0
						entries := drain(t, readSet, rangeScan(start, end, client.ScanOptions{Reverse: backwards, Limit: limit}))
						last := ""
						if limit != nil && len(entries) == int(*limit) {
							last = string(entries[len(entries)-1].Key)
							more := slices.ContainsFunc(slices.Collect(maps.Keys(model.versions)), func(key string) bool {
								return inRange(key, start, end) && (backwards && key < last || !backwards && key > last)
							})
							if !more {
								last = ""
							}
						}
						reads = append(reads, func() bool {
							return model.changedSince(since, func(key string) bool {
								return inRange(key, start, end) && (last == "" || backwards && key >= last || !backwards && key <= last)
							})
						})
					}
					writeByOtherClient()
				}
			})
			refused := slices.ContainsFunc(reads, func(changed func() bool) bool { return changed() })
			expectRefused(t, err, refused)
			outcomes[refused]++
			if !refused {
				model.write("out", false)
			}
		}
		if min(outcomes[true], outcomes[false]) <= 40 {
			t.Fatalf("the outcomes are %v", outcomes)
		}
		sequence, _ := fixture.stub.snapshot()
		expectEqual(t, sequence, model.sequence)
	})
}

func TestClientsConcurrentTransfersKeepTheTotal(t *testing.T) {
	const accounts = 4
	forEachStubFixture(t, func(t *testing.T, fixture stubFixture) {
		setup := fixture.login()
		for number := range accounts {
			must(setup.Put(fmt.Appendf(nil, "account/%d", number), []byte("100")))(t)
		}
		var threads sync.WaitGroup
		for seed := range uint64(8) {
			connection := fixture.login()
			threads.Add(1)
			go func() {
				defer threads.Done()
				generator := rand.New(rand.NewPCG(seed, 0))
				for range 25 {
					chosen := generator.Perm(accounts)
					source, target := fmt.Sprintf("account/%d", chosen[0]), fmt.Sprintf("account/%d", chosen[1])
					err := connection.run(t, 10_000, func(readSet readSetUnderTest) error {
						entries, err := readSet.open(t, prefixScan("account/", client.ScanOptions{}))(0)
						if err != nil {
							return err
						}
						balances := map[string]int{}
						for _, entry := range entries {
							balances[string(entry.Key)], err = strconv.Atoi(string(entry.Value))
							if err != nil {
								return err
							}
						}
						count, err := readSet.Count([]byte("account/"))
						if err != nil || count != accounts {
							return errors.Join(err, errors.New("an account is missing"))
						}
						readSet.Put([]byte(source), strconv.AppendInt(nil, int64(balances[source]-1), 10))
						readSet.Put([]byte(target), strconv.AppendInt(nil, int64(balances[target]+1), 10))
						return nil
					})
					if err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		threads.Wait()
		total := 0
		for _, entry := range drain(t, setup, rangeScan("account/", "account0", client.ScanOptions{})) {
			balance, err := strconv.Atoi(string(entry.Value))
			expectEqual(t, err, nil)
			total += balance
		}
		expectEqual(t, total, 100*accounts)
	})
}
