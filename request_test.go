package main

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// encodeRequest writes a decoded request as the protocol lays its fields out.
func encodeRequest(r request) []byte {
	switch r.operation {
	case opGet:
		body := getRequest(string(r.key))
		body[len(body)-9] = r.flags
		return binary.BigEndian.AppendUint64(body[:len(body)-8], r.version)
	case opMultiGet:
		body := append([]byte{opMultiGet}, uint32Bytes(uint32(len(r.keys)))...)
		for _, key := range r.keys {
			body = appendBytes(body, key)
		}
		return body
	case opScan:
		return scanRequest(string(r.key), r.flags, string(r.after), r.limit)
	case opRangeScan:
		return rangeScanRequest(string(r.key), string(r.end), r.flags, string(r.after), r.limit)
	case opRangeDelete:
		return rangeDeleteRequest(string(r.key), string(r.end), r.limit)
	case opCount:
		return countRequest(string(r.key), r.grouping, r.parameter)
	case opPut:
		return putRequest(string(r.key), string(r.value))
	case opPutReturningPrevious:
		return putReturningPreviousRequest(string(r.key), string(r.value))
	case opDelete, opDeleteReturningPrevious, opDeleteCredential, opDeleteProjectKeys:
		return appendBytes([]byte{r.operation}, r.key)
	case opTransaction:
		return transactionRequest(r.conditions, r.effects)
	case opLease:
		return leaseRequest(string(r.key), string(r.value), r.milliseconds)
	case opSetCredential:
		return setCredentialRequest(string(r.key), string(r.value))
	case opSetCompressionDictionary:
		return setCompressionDictionaryRequest(r.number, r.dictionary)
	case opStream:
		return streamRequest(r.segment, r.offset, r.value)
	case opStreamSynchronous:
		return synchronousStreamRequest(r.segment, r.offset, r.value, r.identity, r.storedSequence)
	}
	return []byte{r.operation}
}

var definedRequests = [][]byte{
	getRequest("k"),
	{opGet, 0, 0, 0, 1, 'k', flagKeysOnly, 0, 0, 0, 0, 0, 0, 0, 9},
	{opMultiGet, 0, 0, 0, 0},
	{opMultiGet, 0, 0, 0, 2, 0, 0, 0, 1, 'a', 0, 0, 0, 0},
	scanRequest("p", flagKeysOnly|flagReverse|flagResume, "p1", 7),
	scanRequest("", 0, "", 0),
	rangeScanRequest("a", "z", flagKeysOnly|flagReverse|flagResume, "m", 7),
	rangeScanRequest("", "", 0, "", 0),
	rangeDeleteRequest("a", "z", 7),
	{opSequence},
	rangeDeleteRequest("", "", 0),
	countRequest("p", groupingNone, 0),
	countRequest("p", groupingByDelimiter, '/'),
	countRequest("p", groupingByLength, 1<<20),
	putRequest("k", "v"),
	putRequest("", ""),
	deleteRequest("k"),
	putReturningPreviousRequest("k", "v"),
	putReturningPreviousRequest("", ""),
	deleteReturningPreviousRequest("k"),
	transactionRequest([]condition{{key: []byte("a"), onValue: true, value: []byte("x")}, {key: []byte("b"), onValue: true}}, nil),
	transactionRequest(nil, nil),
	transactionRequest([]condition{{key: []byte("a"), absent: true}, {key: []byte("b"), version: 3}, {key: []byte("c"), onRange: true, since: 9, end: []byte("d")}, {onRange: true}},
		[]effect{{operation: effectPut, key: []byte("a"), value: []byte("1")}, {operation: effectDelete, key: []byte("b")}, {operation: effectAdd, key: []byte("c"), amount: -5}}),
	leaseRequest("k", "owner", maxLeaseMilliseconds),
	setCredentialRequest("name", "password"),
	setCompressionDictionaryRequest(1, []byte("dictionary")),
	setCompressionDictionaryRequest(1<<32-1, nil),
	{opDeleteCredential, 0, 0, 0, 1, 'n'},
	{opListCredentials},
	{opDeleteProjectKeys, 0, 0, 0, 1, 'n'},
	streamRequest(0, 0, nil),
	streamRequest(7, 1<<40, []byte("twelve bytes")),
	synchronousStreamRequest(0, 0, nil, bytes.Repeat([]byte{1}, identityBytes), 0),
	synchronousStreamRequest(7, 1<<40, []byte("twelve bytes"), bytes.Repeat([]byte{0xff}, identityBytes), 1<<63),
}

// These bodies each break one rule of the protocol.
var malformedRequests = map[string][]byte{
	"an empty body":                                            {},
	"the operation 0":                                          {0},
	"the operation 14":                                         {14},
	"a sequence request with a field":                          {opSequence, 0},
	"the operation 23":                                         {23},
	"a dictionary request without its bytes":                   setCompressionDictionaryRequest(1, []byte("d"))[:6],
	"a dictionary request with a byte at its end":              append(setCompressionDictionaryRequest(1, []byte("d")), 0),
	"a synchronous stream request without fields":              {opStreamSynchronous},
	"a synchronous stream request without its sequence":        synchronousStreamRequest(0, 0, nil, make([]byte, identityBytes), 0)[:25],
	"a synchronous stream request with a short identity":       append(synchronousStreamRequest(0, 0, nil, make([]byte, identityBytes), 0)[:25], make([]byte, 7+8)...),
	"a synchronous stream request with a tail of 11 bytes":     synchronousStreamRequest(0, 12, []byte("eleven byte"), make([]byte, identityBytes), 0),
	"a synchronous stream request with a byte at its end":      append(synchronousStreamRequest(0, 0, nil, make([]byte, identityBytes), 0), 0),
	"an operation 20 body with an identity and a sequence":     append([]byte{opStream}, synchronousStreamRequest(0, 0, nil, make([]byte, identityBytes), 0)[1:]...),
	"a stream request without fields":                          {opStream},
	"a stream request with a tail of 11 bytes":                 streamRequest(0, 12, []byte("eleven byte")),
	"a stream request with a tail of 13 bytes":                 streamRequest(0, 12, []byte("thirteen byte")),
	"a stream request with a byte at its end":                  append(streamRequest(0, 0, nil), 0),
	"a stream request without its tail":                        streamRequest(0, 0, nil)[:13],
	"a get with a byte after its version":                      append(getRequest("k"), 0),
	"a get without its version":                                getRequest("k")[:6],
	"a get with the flag 2":                                    {opGet, 0, 0, 0, 1, 'k', 2, 0, 0, 0, 0, 0, 0, 0, 0},
	"a key longer than the body":                               {opDelete, 0, 0, 0, 9, 'k'},
	"a key of 4 GiB":                                           {opDelete, 0xff, 0xff, 0xff, 0xff, 'k'},
	"a multi-get with fewer keys than its count":               {opMultiGet, 0, 0, 0, 2, 0, 0, 0, 1, 'a'},
	"a multi-get with a count of 4 billion":                    {opMultiGet, 0xff, 0xff, 0xff, 0xff},
	"a scan with the flag 8":                                   scanRequest("p", 8, "", 0),
	"a scan with a cursor and without resume":                  scanRequest("p", 0, "p1", 0),
	"a range scan with the flag 8":                             rangeScanRequest("a", "z", 8, "", 0),
	"a range scan with a cursor, no resume":                    rangeScanRequest("a", "z", 0, "m", 0),
	"a range scan without its cursor":                          rangeScanRequest("a", "z", 0, "", 0)[:12],
	"a range scan with a byte after its limit":                 append(rangeScanRequest("a", "z", 0, "", 0), 0),
	"a range delete without its limit":                         rangeDeleteRequest("a", "z", 0)[:11],
	"a range delete with a byte after its limit":               append(rangeDeleteRequest("a", "z", 0), 0),
	"a count with the grouping 3":                              countRequest("p", 3, 0),
	"a count with a parameter and no grouping":                 countRequest("p", groupingNone, 1),
	"a count with a delimiter of 256":                          countRequest("p", groupingByDelimiter, 256),
	"a put returning the previous without a value":             {opPutReturningPrevious, 0, 0, 0, 1, 'k'},
	"a put returning the previous with a byte after its value": append(putReturningPreviousRequest("k", "v"), 0),
	"a delete returning the previous with a value":             append(deleteReturningPreviousRequest("k"), 0, 0, 0, 0),
	"a delete returning the previous without a key":            {opDeleteReturningPrevious},
	"a put without a value":                                    {opPut, 0, 0, 0, 1, 'k'},
	"a transaction with the condition type 4":                  {opTransaction, 0, 0, 0, 1, 0, 0, 0, 1, 'k', 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
	"a value condition without its value":                      {opTransaction, 0, 0, 0, 1, 0, 0, 0, 1, 'k', 3, 0, 0, 0, 0, 0, 0, 0, 0},
	"a value condition with a version":                         transactionRequest([]condition{{key: []byte("k"), onValue: true, version: 1}}, nil),
	"a value condition with a byte after its value":            append(transactionRequest([]condition{{key: []byte("k"), onValue: true, value: []byte("v")}}, nil), 0),
	"a range condition without its end":                        {opTransaction, 0, 0, 0, 1, 0, 0, 0, 1, 'k', 2, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0},
	"a range condition with a short end":                       {opTransaction, 0, 0, 0, 1, 0, 0, 0, 1, 'k', 2, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 2, 'e', 0, 0, 0, 0},
	"a range condition with a byte after its end":              append(transactionRequest([]condition{{key: []byte("k"), onRange: true, since: 5}}, nil), 0),
	"a version condition with an end":                          {opTransaction, 0, 0, 0, 1, 0, 0, 0, 1, 'k', 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 1, 'e', 0, 0, 0, 0},
	"a transaction with absence and a version":                 transactionRequest([]condition{{key: []byte("k"), absent: true, version: 1}}, nil),
	"a transaction with the effect 3":                          {opTransaction, 0, 0, 0, 0, 0, 0, 0, 1, 3, 0, 0, 0, 1, 'k'},
	"a transaction without its effect count":                   {opTransaction, 0, 0, 0, 0},
	"a lease of more than 365 days":                            leaseRequest("k", "o", maxLeaseMilliseconds+1),
	"a credential list with a field":                           {opListCredentials, 0},
}

func TestDecodeRequestAcceptsTheDefinedBodies(t *testing.T) {
	for _, body := range definedRequests {
		decoded, defined := decodeRequest(body)
		if !defined {
			t.Errorf("the body %q is refused", body)
		} else if encoded := encodeRequest(decoded); !bytes.Equal(encoded, body) {
			t.Errorf("the body %q decodes to the fields of %q", body, encoded)
		}
	}
	for broken, body := range malformedRequests {
		if _, defined := decodeRequest(body); defined {
			t.Errorf("%s is accepted", broken)
		}
	}
}

// FuzzDecodeRequest requires that each body decodes to the fields that encode to it, or is refused.
func FuzzDecodeRequest(f *testing.F) {
	for _, body := range definedRequests {
		f.Add(body)
	}
	for _, body := range malformedRequests {
		f.Add(body)
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		decoded, defined := decodeRequest(body)
		if !defined {
			return
		}
		if encoded := encodeRequest(decoded); !bytes.Equal(encoded, body) {
			t.Fatalf("the body %q decodes to the fields of %q", body, encoded)
		}
	})
}

func helloFrame(name, password string) []byte {
	return appendBytes(appendBytes([]byte{protocolVersion}, []byte(name)), []byte(password))
}

func getRequest(key string) []byte {
	return binary.BigEndian.AppendUint64(append(appendBytes([]byte{opGet}, []byte(key)), 0), 0)
}

func putRequest(key, value string) []byte {
	return appendBytes(appendBytes([]byte{opPut}, []byte(key)), []byte(value))
}

func deleteRequest(key string) []byte { return appendBytes([]byte{opDelete}, []byte(key)) }

func putReturningPreviousRequest(key, value string) []byte {
	return append([]byte{opPutReturningPrevious}, putRequest(key, value)[1:]...)
}

func deleteReturningPreviousRequest(key string) []byte {
	return append([]byte{opDeleteReturningPrevious}, deleteRequest(key)[1:]...)
}

func scanRequest(prefix string, flags byte, after string, limit uint32) []byte {
	body := append(appendBytes([]byte{opScan}, []byte(prefix)), flags)
	return binary.BigEndian.AppendUint32(appendBytes(body, []byte(after)), limit)
}

func rangeScanRequest(start, end string, flags byte, after string, limit uint32) []byte {
	body := append(appendBytes(appendBytes([]byte{opRangeScan}, []byte(start)), []byte(end)), flags)
	return binary.BigEndian.AppendUint32(appendBytes(body, []byte(after)), limit)
}

func rangeDeleteRequest(start, end string, limit uint32) []byte {
	return binary.BigEndian.AppendUint32(appendBytes(appendBytes([]byte{opRangeDelete}, []byte(start)), []byte(end)), limit)
}

func countRequest(prefix string, grouping byte, parameter uint32) []byte {
	return binary.BigEndian.AppendUint32(append(appendBytes([]byte{opCount}, []byte(prefix)), grouping), parameter)
}

func leaseRequest(key, owner string, milliseconds uint64) []byte {
	return binary.BigEndian.AppendUint64(appendBytes(appendBytes([]byte{opLease}, []byte(key)), []byte(owner)), milliseconds)
}

func setCredentialRequest(name, password string) []byte {
	return appendBytes(appendBytes([]byte{opSetCredential}, []byte(name)), []byte(password))
}

func setCompressionDictionaryRequest(number uint32, dictionary []byte) []byte {
	return appendBytes(binary.BigEndian.AppendUint32([]byte{opSetCompressionDictionary}, number), dictionary)
}

func transactionRequest(conditions []condition, effects []effect) []byte {
	body := binary.BigEndian.AppendUint32([]byte{opTransaction}, uint32(len(conditions)))
	for _, required := range conditions {
		conditionByte := byte(conditionVersion)
		if required.absent {
			conditionByte = conditionAbsent
		} else if required.onRange {
			conditionByte = conditionRange
		} else if required.onValue {
			conditionByte = conditionValue
		}
		body = append(appendBytes(body, required.key), conditionByte)
		if required.onRange {
			body = appendBytes(binary.BigEndian.AppendUint64(body, required.since), required.end)
		} else {
			body = binary.BigEndian.AppendUint64(body, required.version)
			if required.onValue {
				body = appendBytes(body, required.value)
			}
		}
	}
	body = binary.BigEndian.AppendUint32(body, uint32(len(effects)))
	for _, change := range effects {
		body = appendBytes(append(body, change.operation), change.key)
		switch change.operation {
		case effectPut:
			body = appendBytes(body, change.value)
		case effectAdd:
			body = binary.BigEndian.AppendUint64(body, uint64(change.amount))
		}
	}
	return body
}

func uint32Bytes(number uint32) []byte { return binary.BigEndian.AppendUint32(nil, number) }

// TestEachDefinedOperationHasOneType requires that every operation of the defined requests is of
// exactly one type: a read, a write that joins a commit, or an administrative operation.
func TestEachDefinedOperationHasOneType(t *testing.T) {
	for _, body := range definedRequests {
		operation := body[0]
		types := 0
		for _, is := range []bool{isRead(operation), isWrite(operation), operation >= opSetCredential} {
			if is {
				types++
			}
		}
		if types != 1 {
			t.Errorf("the operation %d is of %d types", operation, types)
		}
	}
}
