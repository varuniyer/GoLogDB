package client_test

import (
	"strings"
	"testing"

	"gologdb/benchmark/client"
	"gologdb/benchmark/internal/testserver"
)

func TestGetPutScanDelete(t *testing.T) {
	connection, err := client.Dial(testserver.Start(t), nil, "ycsb", testserver.ProjectPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	for _, storedKey := range []string{"a/1", "a/2", "a/3", "b/1"} {
		if err := connection.Put([]byte(storedKey), []byte("value of "+storedKey)); err != nil {
			t.Fatal(err)
		}
	}
	found, version, value, hasValue, err := connection.Get([]byte("a/2"), 0, 0)
	if err != nil || !found || !hasValue || string(value) != "value of a/2" || version == 0 {
		t.Fatalf("Get(a/2) = %v %d %q %v %v", found, version, value, hasValue, err)
	}
	if found, _, _, _, err := connection.Get([]byte("missing"), 0, 0); err != nil || found {
		t.Fatalf("Get(missing) = %v %v", found, err)
	}
	if _, _, _, hasValue, err := connection.Get([]byte("a/2"), client.FlagKeysOnly, 0); err != nil || hasValue {
		t.Fatalf("a keys-only Get returned a value: %v %v", hasValue, err)
	}
	var keys []string
	more, last, n, err := connection.Scan([]byte("a/"), client.FlagResume, []byte("a/1"), 1, func(key []byte, _ uint64, value []byte) {
		keys = append(keys, string(key)+"="+string(value))
	})
	if err != nil || !more || n != 1 || string(last) != "a/2" || strings.Join(keys, ",") != "a/2=value of a/2" {
		t.Fatalf("Scan after a/1 = %v %q %d %v %v", more, last, n, keys, err)
	}
	if err := connection.Delete([]byte("a/2")); err != nil {
		t.Fatal(err)
	}
	if found, _, _, _, err := connection.Get([]byte("a/2"), 0, 0); err != nil || found {
		t.Fatalf("Get(a/2) after Delete = %v %v", found, err)
	}
}

func TestMultiGetCountAndTransactionAndLeaseOperations(t *testing.T) {
	var counts client.Counts
	connection, err := client.DialCountingBytes(testserver.Start(t), nil, "ycsb", testserver.ProjectPassword, &counts)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	for _, storedKey := range []string{"t/a/1", "t/a/2", "t/b/1", "t/b/2", "t/b/3"} {
		if err := connection.Put([]byte(storedKey), []byte("v"+storedKey)); err != nil {
			t.Fatal(err)
		}
	}
	var found []string
	answered, err := connection.MultiGet([][]byte{[]byte("t/a/1"), []byte("nothing"), []byte("t/b/3")}, func(i int, _ uint64, value []byte) {
		found = append(found, string(value))
	})
	if err != nil || answered != 3 || strings.Join(found, ",") != "vt/a/1,vt/b/3" {
		t.Fatalf("MultiGet = %d %v %v", answered, found, err)
	}
	if n, err := connection.Count([]byte("t/b/")); err != nil || n != 3 {
		t.Fatalf("Count(t/b/) = %d %v", n, err)
	}
	if groups, err := connection.CountByDelimiter([]byte("t/"), '/'); err != nil || groups != 2 {
		t.Fatalf("CountByDelimiter(t/) = %d %v", groups, err)
	}
	var reversed []string
	if _, _, _, err := connection.Scan([]byte("t/b/"), client.FlagReverse|client.FlagKeysOnly, nil, 2, func(key []byte, _ uint64, value []byte) {
		reversed = append(reversed, string(key))
		if value != nil {
			t.Errorf("a keys-only scan returned a value for %s", key)
		}
	}); err != nil || strings.Join(reversed, ",") != "t/b/3,t/b/2" {
		t.Fatalf("reverse scan = %v %v", reversed, err)
	}
	_, version, _, _, err := connection.Get([]byte("t/a/1"), client.FlagKeysOnly, 0)
	if err != nil {
		t.Fatal(err)
	}
	if found, again, _, hasValue, err := connection.Get([]byte("t/a/1"), 0, version); err != nil || !found || again != version || hasValue {
		t.Fatalf("Get at the held version = %v %d %v %v", found, again, hasValue, err)
	}
	applied, err := connection.Transaction([]client.Condition{{Key: []byte("t/a/1"), Version: version}},
		[]client.Effect{{Type: 0, Key: []byte("t/a/1"), Value: []byte("new")}, {Type: 2, Key: []byte("counter"), Amount: 5}})
	if err != nil || !applied {
		t.Fatalf("Transaction at the version = %v %v", applied, err)
	}
	if applied, err := connection.Transaction([]client.Condition{{Key: []byte("t/a/1"), Version: version}}, nil); err != nil || applied {
		t.Fatalf("Transaction at the old version = %v %v", applied, err)
	}
	if _, _, value, _, err := connection.Get([]byte("counter"), 0, 0); err != nil || string(value) != "5" {
		t.Fatalf("counter = %q %v", value, err)
	}
	if taken, err := connection.Lease([]byte("lease"), []byte("one"), 60000); err != nil || !taken {
		t.Fatalf("first lease = %v %v", taken, err)
	}
	if taken, err := connection.Lease([]byte("lease"), []byte("two"), 60000); err != nil || taken {
		t.Fatalf("lease of another owner = %v %v", taken, err)
	}
	if counts.Sent.Load() == 0 || counts.Received.Load() == 0 {
		t.Fatalf("the counts hold %d and %d bytes", counts.Sent.Load(), counts.Received.Load())
	}
}

func TestTLS(t *testing.T) {
	address, certificateFile := testserver.StartTLS(t)
	tlsConfiguration, err := client.TLSConfiguration(certificateFile)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := client.Dial(address, tlsConfiguration, "ycsb", testserver.ProjectPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if err := connection.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
}

func TestRangeOperationsAndConditions(t *testing.T) {
	connection, err := client.Dial(testserver.Start(t), nil, "ycsb", testserver.ProjectPassword)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	for _, storedKey := range []string{"a/1", "a/2", "a/3", "b/1"} {
		if err := connection.Put([]byte(storedKey), []byte("v"+storedKey)); err != nil {
			t.Fatal(err)
		}
	}
	var keys []string
	sequence, more, n, err := connection.RangeScan([]byte("a/2"), []byte("b/1"), client.FlagKeysOnly, nil, 10, func(key []byte, _ uint64, _ []byte) { keys = append(keys, string(key)) })
	if err != nil || more || n != 2 || strings.Join(keys, ",") != "a/2,a/3" || sequence == 0 {
		t.Fatalf("RangeScan = %d %v %d %v %v", sequence, more, n, keys, err)
	}
	if last, err := connection.Sequence(); err != nil || last != sequence {
		t.Fatalf("Sequence = %d %v, and the range scan read %d", last, err, sequence)
	}
	unchanged := []client.Condition{{Key: []byte("a/"), End: []byte("b"), OnRange: true, Since: sequence}}
	if applied, err := connection.Transaction(unchanged, []client.Effect{{Type: 2, Key: []byte("counter"), Amount: 1}}); err != nil || !applied {
		t.Fatalf("the range condition on an unchanged range = %v %v", applied, err)
	}
	holds := []client.Condition{{Key: []byte("a/1"), OnValue: true, Value: []byte("va/1")}}
	if applied, err := connection.Transaction(holds, nil); err != nil || !applied {
		t.Fatalf("the value condition on the held value = %v %v", applied, err)
	}
	holds[0].Value = []byte("other")
	if applied, err := connection.Transaction(holds, nil); err != nil || applied {
		t.Fatalf("the value condition on another value = %v %v", applied, err)
	}
	if err := connection.Put([]byte("a/9"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if applied, err := connection.Transaction(unchanged, nil); err != nil || applied {
		t.Fatalf("the range condition after a put into the range = %v %v", applied, err)
	}
	previous := func(held bool, value string, got client.Previous) {
		t.Helper()
		if got.Held != held || string(got.Value) != value {
			t.Fatalf("the previous value is %v %q, and %v %q is expected", got.Held, got.Value, held, value)
		}
	}
	_, got, err := connection.PutReturningPrevious([]byte("a/9"), []byte("y"))
	if err != nil {
		t.Fatal(err)
	}
	previous(true, "x", got)
	_, got, err = connection.DeleteReturningPrevious([]byte("a/9"))
	if err != nil {
		t.Fatal(err)
	}
	previous(true, "y", got)
	_, got, err = connection.DeleteReturningPrevious([]byte("a/9"))
	if err != nil {
		t.Fatal(err)
	}
	previous(false, "", got)
	deleted, more, err := connection.RangeDelete([]byte("a/"), []byte("b"), 2)
	if err != nil || deleted != 2 || !more {
		t.Fatalf("RangeDelete = %d %v %v", deleted, more, err)
	}
	if count, err := connection.Count([]byte("a/")); err != nil || count != 1 {
		t.Fatalf("the range holds %d keys after the delete, %v", count, err)
	}
}
