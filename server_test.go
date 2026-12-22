package main

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"gologdb/store"
)

func keepLimits(*limits) {}

// everything is the limit of a scan that lists its whole range.
const everything = math.MaxUint32

// newProject sets a project's credential through a new administrative connection and logs the project in.
func newProject(t *testing.T, address string, encryption *tls.Config, name string) *testClient {
	t.Helper()
	login(t, address, encryption, adminName, adminPassword).must(t, statusOK, setCredentialRequest(name, name+" password"))
	return login(t, address, encryption, name, name+" password")
}

func TestEachOperationOverTCPAndTLS(t *testing.T) {
	serverTLS, clientTLS := newCertificate(t, t.TempDir())
	for name, tlsConfigurations := range map[string][2]*tls.Config{"TCP": {nil, nil}, "TLS": {serverTLS, clientTLS}} {
		t.Run(name, func(t *testing.T) {
			_, address := startServer(t, tlsConfigurations[0], keepLimits)
			c := newProject(t, address, tlsConfigurations[1], "one")
			first := c.must(t, statusOK, putRequest("a/1", "x")).uint64()
			second := c.must(t, statusOK, putRequest("a/2", "yy")).uint64()
			third := c.must(t, statusOK, putRequest("b/1", "zzz")).uint64()
			if second != first+1 || third != second+1 {
				t.Fatalf("three commits take the versions %d, %d, and %d", first, second, third)
			}
			if value, version, found := c.get(t, "a/2"); value != "yy" || version != second || !found {
				t.Fatalf("a/2 reads as %q at %d, %v", value, version, found)
			}
			if _, _, found := c.get(t, "a/3"); found {
				t.Fatal("a/3 is found")
			}
			held := binary.BigEndian.AppendUint64(append(appendBytes([]byte{operationGet}, []byte("a/2")), 0), second)
			if f := c.must(t, statusOK, held); f.byte() != 1 || f.uint64() != second || f.byte() != 0 || len(f.rest) != 0 {
				t.Fatal("a get with the key's version returns another reply than the version alone")
			}
			held[len(held)-9], held[len(held)-1] = flagKeysOnly, 0
			if f := c.must(t, statusOK, held); f.byte() != 1 || f.uint64() != second || f.byte() != 0 || len(f.rest) != 0 {
				t.Fatal("a get without the value returns another reply than the version alone")
			}
			f := c.must(t, statusOK, encodeRequest(request{operation: operationMultiGet, keys: [][]byte{[]byte("b/1"), []byte("c"), []byte("a/1")}}))
			if f.byte() != 0 || f.uint32() != 3 || f.byte() != 1 || f.uint64() != third || string(f.bytes()) != "zzz" || f.byte() != 0 ||
				f.byte() != 1 || f.uint64() != first || string(f.bytes()) != "x" || len(f.rest) != 0 {
				t.Fatal("the multi-get returns another reply than b/1, a missing key, and a/1")
			}
			for _, scanned := range []struct {
				prefix string
				flags  byte
				after  string
				limit  uint32
				keys   string
				more   bool
			}{
				{"", 0, "", everything, "a/1 a/2 b/1", false},
				{"a/", 0, "", 3, "a/1 a/2", false},
				{"", flagReverse, "", 3, "b/1 a/2 a/1", false},
				{"", 0, "", 2, "a/1 a/2", true},
				{"", flagResume, "a/2", 1, "b/1", false},
				{"", 0, "", 0, "", true},
				{"c", 0, "", 0, "", false},
				{"", flagResume | flagReverse, "a/2", 1, "a/1", false},
				{"", flagResume | flagReverse, "b/1", 1, "a/2", true},
				{"a/", flagResume, "b/1", everything, "", false},
				{"c", 0, "", everything, "", false},
			} {
				listed := c.scan(t, scanned.prefix, scanned.flags, scanned.after, scanned.limit)
				if strings.Join(listed.keys, " ") != scanned.keys || listed.more != scanned.more {
					t.Errorf("the scan %+v lists %q with more as %v", scanned, listed.keys, listed.more)
				}
			}
			for _, ranged := range []struct {
				start, end string
				flags      byte
				after      string
				limit      uint32
				keys       string
				more       bool
			}{
				{"", "", 0, "", everything, "a/1 a/2 b/1", false},
				{"a/2", "b/1", 0, "", everything, "a/2", false},
				{"a/2", "b/1", flagReverse, "", everything, "a/2", false},
				{"a/1", "", flagReverse, "", everything, "b/1 a/2 a/1", false},
				{"a/", "b", 0, "", 1, "a/1", true},
				{"a/", "b", flagResume, "a/1", 1, "a/2", false},
				{"a/", "b", flagResume | flagReverse, "a/2", 1, "a/1", false},
				{"b/1", "a/", 0, "", everything, "", false},
				{"b/1", "b/1", 0, "", everything, "", false},
				{"a/1", "b/1", 0, "", 0, "", true},
			} {
				listed, sequence := c.rangeScan(t, ranged.start, ranged.end, ranged.flags, ranged.after, ranged.limit)
				if strings.Join(listed.keys, " ") != ranged.keys || listed.more != ranged.more || sequence != third {
					t.Errorf("the range scan %+v lists %q with more as %v at the sequence %d", ranged, listed.keys, listed.more, sequence)
				}
			}
			if listed := c.scan(t, "a/", 0, "", everything); !slices.Equal(listed.values, []string{"x", "yy"}) {
				t.Errorf("the scan of a/ returns the values %q", listed.values)
			}
			if listed := c.scan(t, "a/", flagKeysOnly, "", everything); listed.values != nil {
				t.Errorf("the keys-only scan returns the values %q", listed.values)
			}
			if count := c.must(t, statusOK, countRequest("a/", groupingNone, 0)).uint64(); count != 2 {
				t.Errorf("the count of a/ is %d", count)
			}
			for _, grouped := range [][]byte{countRequest("", groupingByDelimiter, '/'), countRequest("", groupingByLength, 2)} {
				f := c.must(t, statusOK, grouped)
				if f.uint32() != 2 || string(f.bytes()) != "a/" || f.uint64() != 2 || string(f.bytes()) != "b/" || f.uint64() != 1 || len(f.rest) != 0 {
					t.Errorf("the grouped count %q returns other groups than a/ with 2 and b/ with 1", grouped)
				}
			}
			fourth := c.must(t, statusOK, deleteRequest("b/1")).uint64()
			if _, _, found := c.get(t, "b/1"); found || fourth != third+1 {
				t.Fatalf("the delete takes the version %d and leaves the key as %v", fourth, found)
			}
			if _, sequence := c.rangeScan(t, "", "", flagKeysOnly, "", 0); sequence != fourth {
				t.Fatalf("a range scan after the delete reports the sequence %d, and the delete took %d", sequence, fourth)
			}
			c.must(t, statusRefused, transactionRequest([]condition{{key: []byte("a/1"), version: second}}, []effect{{operation: effectDelete, key: []byte("a/1")}}))
			c.must(t, statusRefused, transactionRequest([]condition{{key: []byte("a/1"), absent: true}}, []effect{{operation: effectDelete, key: []byte("a/1")}}))
			f = c.must(t, statusOK, transactionRequest([]condition{{key: []byte("a/1"), version: first}, {key: []byte("b/1"), absent: true}}, []effect{
				{operation: effectPut, key: []byte("a/1"), value: []byte("new")}, {operation: effectDelete, key: []byte("a/2")},
				{operation: effectAdd, key: []byte("n"), amount: 5}, {operation: effectAdd, key: []byte("n"), amount: -7}}))
			if fifth := f.uint64(); fifth != fourth+1 || f.uint32() != 2 || int64(f.uint64()) != 5 || int64(f.uint64()) != -2 || len(f.rest) != 0 {
				t.Fatalf("the transaction returns another reply than the version %d and the sums 5 and -2", fourth+1)
			}
			if listed := c.scan(t, "", 0, "", everything); strings.Join(listed.keys, " ")+" "+strings.Join(listed.values, " ") != "a/1 n new -2" {
				t.Fatalf("after the transaction the store holds %q with %q", listed.keys, listed.values)
			}
			// A refused add leaves the transaction's earlier put out of the store.
			c.must(t, statusInvalid, transactionRequest(nil, []effect{{operation: effectPut, key: []byte("q"), value: []byte("1")}, {operation: effectAdd, key: []byte("a/1"), amount: 1}}))
			if _, _, found := c.get(t, "q"); found {
				t.Fatal("a transaction with a refused add put its first key")
			}
			before := time.Now()
			expiry := time.Unix(0, int64(c.must(t, statusOK, leaseRequest("lease", "me", 60_000)).uint64()))
			if expiry.Before(before.Add(time.Minute)) || expiry.After(time.Now().Add(time.Minute)) {
				t.Fatalf("a lease of a minute at %v expires at %v", before, expiry)
			}
			if holder := c.must(t, statusRefused, leaseRequest("lease", "you", 1)).uint64(); int64(holder) != expiry.UnixNano() {
				t.Fatalf("a refused lease returns the expiry %d, and the holder's is %d", holder, expiry.UnixNano())
			}
			if renewed := c.must(t, statusOK, leaseRequest("lease", "me", 1)).uint64(); int64(renewed) >= expiry.UnixNano() {
				t.Fatal("the owner's lease of a millisecond expires after its lease of a minute")
			}
			time.Sleep(5 * time.Millisecond)
			c.must(t, statusOK, leaseRequest("lease", "you", 1))
			c.must(t, statusInvalid, leaseRequest("a/1", "me", 1))
			for _, key := range []string{"rd/1", "rd/2", "rd/3", "rd0"} {
				c.must(t, statusOK, putRequest(key, "v"))
			}
			written := c.must(t, statusOK, putRequest("rd/4", "v")).uint64()
			if done := c.deleteRange(t, "rd/", "rd0", 1); done != (deletion{sequence: written + 1, deleted: 1, more: true, last: "rd/1"}) {
				t.Fatalf("the range delete with a limit of 1 returns %+v", done)
			}
			if done := c.deleteRange(t, "rd/2", "", 0); done != (deletion{sequence: written + 2, more: true}) {
				t.Fatalf("the range delete with a limit of 0 returns %+v", done)
			}
			if done := c.deleteRange(t, "rd/", "rd0", everything); done != (deletion{sequence: written + 2, deleted: 3, last: "rd/4"}) {
				t.Fatalf("the range delete of the rest of rd/ returns %+v", done)
			}
			if done := c.deleteRange(t, "rd0", "rd", everything); done != (deletion{sequence: written + 3}) {
				t.Fatalf("the range delete with a start above its end returns %+v", done)
			}
			if listed := c.scan(t, "rd", flagKeysOnly, "", everything); strings.Join(listed.keys, " ") != "rd0" {
				t.Fatalf("after the range deletes rd lists %q", listed.keys)
			}
		})
	}
}

// TestPipelinedWritesShareOneCommit sends writes in one segment to a committer that collects
// nothing. The committer reads the clock once for a commit, so equal expiries show one commit.
func TestPipelinedWritesShareOneCommit(t *testing.T) {
	_, address := startServer(t, nil, func(l *limits) { l.groupBytes = 0 })
	c := newProject(t, address, nil, "one")
	alone := c.must(t, statusOK, putRequest("alone", "")).uint64()
	var frames []byte
	for i := range 100 {
		body := putRequest(fmt.Sprint("k", i), "v")
		if i%2 == 1 {
			body = leaseRequest(fmt.Sprint("lease", i), "me", 1000)
		}
		frames = append(append(frames, uint32Bytes(uint32(len(body)))...), body...)
	}
	// A get behind the writes ends their submission and reads their commit.
	body := getRequest("k98")
	frames = append(append(frames, uint32Bytes(uint32(len(body)))...), body...)
	if _, err := c.socket.Write(frames); err != nil {
		t.Fatal(err)
	}
	var expiry uint64
	for i := range 100 {
		reply, err := c.receive()
		if err != nil || len(reply) != 9 || reply[0] != statusOK {
			t.Fatalf("the write %d answers %q, %v", i, reply, err)
		}
		number := binary.BigEndian.Uint64(reply[1:])
		if i%2 == 0 && number != alone+1+uint64(i) {
			t.Fatalf("the put %d takes the version %d, and the write before the pipeline took %d", i, number, alone)
		}
		if i == 1 {
			expiry = number
		}
		if i%2 == 1 && number != expiry {
			t.Fatalf("the lease %d expires at %d, and the first lease of its commit at %d", i, number, expiry)
		}
	}
	if reply, err := c.receive(); err != nil || !bytes.HasSuffix(reply, []byte{0, 0, 0, 1, 'v'}) {
		t.Fatalf("the get behind the writes answers %q, %v", reply, err)
	}
	if next := c.must(t, statusOK, putRequest("alone", "")).uint64(); next != alone+101 {
		t.Fatalf("the put after the pipelined writes takes the version %d, and the test expects %d", next, alone+101)
	}
	// Leases in two commits take two readings of the clock.
	if again := c.must(t, statusOK, leaseRequest("lease1", "me", 1000)).uint64(); again <= expiry {
		t.Fatalf("a lease in a later commit expires at %d, and the earlier commit's at %d", again, expiry)
	}
}

// TestARangeScanBetweenPipelinedWritesReadsTheStore sends a put, a range scan, and a put in one
// segment. The scan ends the first put's submission and reads its commit.
func TestARangeScanBetweenPipelinedWritesReadsTheStore(t *testing.T) {
	_, address := startServer(t, nil, func(l *limits) { l.groupBytes = 0 })
	c := newProject(t, address, nil, "one")
	var frames []byte
	for _, body := range [][]byte{putRequest("a", "1"), rangeScanRequest("", "", flagKeysOnly, "", everything), putRequest("b", "2")} {
		frames = append(append(frames, uint32Bytes(uint32(len(body)))...), body...)
	}
	if _, err := c.socket.Write(frames); err != nil {
		t.Fatal(err)
	}
	first, err := c.receive()
	if err != nil || len(first) != 9 || first[0] != statusOK {
		t.Fatalf("the first put answers %q, %v", first, err)
	}
	scanned, err := c.receive()
	if err != nil || len(scanned) < 14 || scanned[0] != statusOK || !bytes.Equal(scanned[1:9], first[1:]) || scanned[9] != 0 || !bytes.Equal(scanned[10:14], []byte{0, 0, 0, 1}) {
		t.Fatalf("the range scan answers %q, %v", scanned, err)
	}
	if second, err := c.receive(); err != nil || len(second) != 9 || binary.BigEndian.Uint64(second[1:]) != binary.BigEndian.Uint64(first[1:])+1 {
		t.Fatalf("the second put answers %q, %v", second, err)
	}
}

// TestARangeDeleteInAGroupCommitSeesThePutsBeforeIt sends two puts, a range delete, and a put in one
// segment. They share one commit, in which the range delete removes the two keys that the puts wrote.
func TestARangeDeleteInAGroupCommitSeesThePutsBeforeIt(t *testing.T) {
	s, address := startServer(t, nil, func(l *limits) { l.groupBytes = 0 })
	c := newProject(t, address, nil, "one")
	var frames []byte
	for _, body := range [][]byte{putRequest("a", "1"), putRequest("b", "2"), rangeDeleteRequest("a", "c", everything), putRequest("c", "3")} {
		frames = append(append(frames, uint32Bytes(uint32(len(body)))...), body...)
	}
	if _, err := c.socket.Write(frames); err != nil {
		t.Fatal(err)
	}
	var replies [4][]byte
	for i := range replies {
		var err error
		if replies[i], err = c.receive(); err != nil || replies[i][0] != statusOK {
			t.Fatalf("the request %d answers %q, %v", i, replies[i], err)
		}
	}
	if deleted := binary.BigEndian.Uint64(replies[2][9:]); deleted != 2 || replies[2][17] != 0 || !bytes.Equal(replies[2][18:], []byte{0, 0, 0, 1, 'b'}) {
		t.Fatalf("the range delete answers %q", replies[2])
	}
	if listed := c.scan(t, "", flagKeysOnly, "", everything); strings.Join(listed.keys, " ") != "c" {
		t.Fatalf("the project lists %q", listed.keys)
	}
	if outside := storedOutside(t, s, "one"); len(outside) != 1 {
		t.Fatalf("the store holds %q outside the project", outside)
	}
}

// storedOutside returns each stored key and value outside one project's prefix, in key order.
func storedOutside(t *testing.T, s *server, project string) (outside []string) {
	t.Helper()
	if err := s.store.View(func(r store.Reader) error {
		entries, _, err := r.Scan(store.Range{}, false, 1<<30)
		for _, entry := range entries {
			if !bytes.HasPrefix(entry.Key, projectPrefix(project)) {
				outside = append(outside, fmt.Sprintf("%q=%q", entry.Key, entry.Value))
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return outside
}

func TestAProjectReachesItsOwnKeysAlone(t *testing.T) {
	s, address := startServer(t, nil, keepLimits)
	// The other projects' names start with, end, and follow the confined project's name.
	const secret = "another project's value"
	for _, other := range []string{"a", "ab", "b", "0"} {
		c := newProject(t, address, nil, other)
		c.must(t, statusOK, putRequest("k", secret))
		c.must(t, statusOK, putRequest("", secret))
		c.must(t, statusOK, leaseRequest("lease", "owner", 3_600_000))
		c.must(t, statusOK, transactionRequest(nil, []effect{{operation: effectAdd, key: []byte("n"), amount: 41}}))
	}
	c := newProject(t, address, nil, "aa")
	before := storedOutside(t, s, "aa")
	if len(before) != 4*4+5 {
		t.Fatalf("the store holds %d entries of the other projects and of the credentials, and the test expects 21", len(before))
	}
	// Each name is a key that another project or a credential holds, or a path toward one.
	names := []string{"", "k", "lease", "n", "\x00", "\x00k", "b\x00k", "/../a\x00k", "../", "\xff", "caa", "cadmin", "pa\x00k", "pab\x00k", "a\x00k"}
	for _, name := range names {
		for _, flags := range []byte{0, flagKeysOnly, flagReverse, flagResume, flagResume | flagReverse} {
			for _, prefix := range []string{"", name} {
				after := ""
				if flags&flagResume != 0 {
					after = name
				}
				if listed := c.scan(t, prefix, flags, after, everything); len(listed.keys) != 0 {
					t.Fatalf("the scan of %q after %q lists %q", prefix, after, listed.keys)
				}
			}
		}
		if _, _, found := c.get(t, name); found {
			t.Fatalf("the get of %q finds a key", name)
		}
		if f := c.must(t, statusOK, encodeRequest(request{operation: operationMultiGet, keys: [][]byte{[]byte(name)}})); !bytes.Equal(f.rest, []byte{0, 0, 0, 0, 1, 0}) {
			t.Fatalf("the multi-get of %q answers %q", name, f.rest)
		}
		for _, counted := range [][]byte{countRequest(name, groupingNone, 0), countRequest(name, groupingByDelimiter, 0), countRequest(name, groupingByLength, 0)} {
			if f := c.must(t, statusOK, counted); len(bytes.Trim(f.rest, "\x00")) != 0 {
				t.Fatalf("the count %q answers %q", counted, f.rest)
			}
		}
		// A condition on another project's key reads the project's own absent key, so it fails,
		// and the absence condition holds.
		c.must(t, statusRefused, transactionRequest([]condition{{key: []byte(name), version: 1}}, nil))
		for version := uint64(1); version < 40; version++ {
			c.must(t, statusRefused, transactionRequest([]condition{{key: []byte(name), version: version}}, []effect{{operation: effectDelete, key: []byte(name)}}))
		}
		c.must(t, statusOK, transactionRequest([]condition{{key: []byte(name), absent: true}}, nil))
	}
	for _, name := range names {
		c.must(t, statusOK, putRequest(name, "own"))
		c.must(t, statusOK, deleteRequest(name))
		c.must(t, statusOK, leaseRequest(name, "intruder", 1))
		if sum := c.must(t, statusOK, transactionRequest(nil, []effect{{operation: effectDelete, key: []byte(name)}, {operation: effectAdd, key: []byte(name), amount: 1}})); !bytes.HasSuffix(sum.rest, []byte{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1}) {
			t.Fatalf("a new counter under %q answers %q", name, sum.rest)
		}
	}
	if listed := c.scan(t, "", 0, "", everything); !slices.Equal(listed.keys, slices.Sorted(slices.Values(names))) {
		t.Fatalf("the project lists %q, and it wrote %q", listed.keys, names)
	}
	for operation := byte(operationSetCredential); operation <= operationDeleteProjectKeys; operation++ {
		c.must(t, statusForbidden, encodeRequest(request{operation: operation, key: []byte("a"), value: []byte("x")}))
	}
	if after := storedOutside(t, s, "aa"); !slices.Equal(after, before) {
		t.Fatalf("the entries outside the project changed from %q to %q", before, after)
	}
	admin := login(t, address, nil, adminName, adminPassword)
	for _, body := range definedRequests {
		if body[0] < operationSetCredential {
			admin.must(t, statusForbidden, body)
		}
	}
	if after := storedOutside(t, s, "aa"); !slices.Equal(after, before) {
		t.Fatalf("the administrative credential's project requests changed the store from %q to %q", before, after)
	}
}
