package main

import "encoding/binary"

// protocolVersion is the first byte of a connection's first frame.
const protocolVersion = 1

// These are a request's operations. The administrative ones are 16 to 19 and 22, and the
// replication credential's are 20 and 21.
const (
	opGet                      = 1
	opMultiGet                 = 2
	opScan                     = 3
	opCount                    = 4
	opPut                      = 5
	opDelete                   = 6
	opTransaction              = 7
	opLease                    = 8
	opRangeScan                = 9
	opRangeDelete              = 10
	opSequence                 = 11
	opPutReturningPrevious     = 12
	opDeleteReturningPrevious  = 13
	opSetCredential            = 16
	opDeleteCredential         = 17
	opListCredentials          = 18
	opDeleteProjectKeys        = 19
	opStream                   = 20
	opStreamSynchronous        = 21
	opSetCompressionDictionary = 22
)

// These are the first byte of a reply.
const (
	statusOK                   = 0
	statusRefused              = 1
	statusMalformed            = 2
	statusForbidden            = 3
	statusAuthenticationFailed = 4
	statusUnsupportedVersion   = 5
	statusTooLarge             = 6
	statusInvalid              = 7
	statusFailed               = 8
	statusFollower             = 9
	statusTooFewFollowers      = 10
	statusUnconfirmed          = 11
)

const (
	flagKeysOnly = 1
	flagReverse  = 2
	flagResume   = 4
)

const (
	groupingNone        = 0
	groupingByDelimiter = 1
	groupingByLength    = 2
)

// These are the types of a condition, the byte after its key.
const (
	conditionVersion = 0
	conditionAbsent  = 1
	conditionRange   = 2
	conditionValue   = 3
)

const (
	effectPut    = 0
	effectDelete = 1
	effectAdd    = 2
)

// isStream reports whether an operation asks for the log, as a follower does.
func isStream(operation byte) bool { return operation == opStream || operation == opStreamSynchronous }

// isRead reports whether an operation reads the store and changes nothing.
func isRead(operation byte) bool {
	return operation >= opGet && operation <= opCount || operation == opRangeScan || operation == opSequence
}

// isWrite reports whether an operation joins a commit of the committer.
func isWrite(operation byte) bool {
	return operation >= opPut && operation <= opLease || operation == opRangeDelete || operation == opPutReturningPrevious || operation == opDeleteReturningPrevious
}

func appendBytes(to, content []byte) []byte {
	return append(binary.BigEndian.AppendUint32(to, uint32(len(content))), content...)
}

// asByte returns a flag as the byte that a reply carries.
func asByte(set bool) byte {
	if set {
		return 1
	}
	return 0
}

// maxLeaseMilliseconds is 365 days, which keeps a lease's expiry inside a time.Duration.
const maxLeaseMilliseconds = 365 * 24 * 60 * 60 * 1000

// A condition requires its key at a version, with absent set requires the key's absence, or with onValue requires the key
// to hold value. With onRange it requires that every key from key up to end is as it was at the sequence number since.
type condition struct {
	key     []byte
	absent  bool
	version uint64
	onRange bool
	end     []byte
	since   uint64
	onValue bool
	value   []byte
}

// An effect is one of a transaction's changes, as its operation says.
type effect struct {
	operation byte
	key       []byte
	value     []byte
	amount    int64
}

// A request holds the fields of one request frame. Each operation uses the fields that the
// protocol gives it, and key holds a scan's or a count's prefix, a range's start, and a credential's name.
type request struct {
	operation      byte
	key            []byte
	end            []byte
	value          []byte
	flags          byte
	version        uint64
	keys           [][]byte
	after          []byte
	limit          uint32
	grouping       byte
	parameter      uint32
	number         uint32
	dictionary     []byte
	conditions     []condition
	effects        []effect
	milliseconds   uint64
	segment        uint32
	offset         uint64
	identity       []byte
	storedSequence uint64
}

// identityBytes is the length of the random bytes that a follower's first start makes.
const identityBytes = 16

// streamRequest returns the body of a stream request: the follower's segment, its offset, and the last 12
// bytes of its log, which are empty at offset 0.
func streamRequest(segment uint32, offset uint64, tail []byte) []byte {
	body := binary.BigEndian.AppendUint32([]byte{opStream}, segment)
	return appendBytes(binary.BigEndian.AppendUint64(body, offset), tail)
}

// synchronousStreamRequest returns the body of a stream request that also reports the follower's identity and
// the sequence number of its stored log.
func synchronousStreamRequest(segment uint32, offset uint64, tail, identity []byte, storedSequence uint64) []byte {
	body := streamRequest(segment, offset, tail)
	body[0] = opStreamSynchronous
	return binary.BigEndian.AppendUint64(append(body, identity...), storedSequence)
}

// fields reads a frame's body from its start. whole turns false at the first field that the
// remaining bytes cannot hold, and every later field then reads as zero.
type fields struct {
	rest  []byte
	whole bool
}

func (f *fields) take(length uint64) []byte {
	if !f.whole || uint64(len(f.rest)) < length {
		f.whole = false
		return nil
	}
	taken := f.rest[:length]
	f.rest = f.rest[length:]
	return taken
}

func (f *fields) byte() byte {
	if taken := f.take(1); taken != nil {
		return taken[0]
	}
	return 0
}

func (f *fields) uint32() uint32 {
	if taken := f.take(4); taken != nil {
		return binary.BigEndian.Uint32(taken)
	}
	return 0
}

func (f *fields) uint64() uint64 {
	if taken := f.take(8); taken != nil {
		return binary.BigEndian.Uint64(taken)
	}
	return 0
}

func (f *fields) bytes() []byte { return f.take(uint64(f.uint32())) }

// decodeRequest reads a request frame's body. It accepts exactly the bodies that the protocol
// defines, so a body with a byte after its last field or with an undefined flag is refused.
func decodeRequest(body []byte) (r request, defined bool) {
	f := fields{rest: body, whole: true}
	r.operation = f.byte()
	switch r.operation {
	case opGet:
		r.key, r.flags, r.version = f.bytes(), f.byte(), f.uint64()
		defined = r.flags <= flagKeysOnly
	case opMultiGet:
		for count := f.uint32(); count > 0 && f.whole; count-- {
			r.keys = append(r.keys, f.bytes())
		}
		defined = true
	case opScan, opRangeScan:
		r.key = f.bytes()
		if r.operation == opRangeScan {
			r.end = f.bytes()
		}
		r.flags, r.after, r.limit = f.byte(), f.bytes(), f.uint32()
		defined = r.flags <= flagKeysOnly|flagReverse|flagResume && (r.flags&flagResume != 0 || len(r.after) == 0)
	case opRangeDelete:
		r.key, r.end, r.limit = f.bytes(), f.bytes(), f.uint32()
		defined = true
	case opCount:
		r.key, r.grouping, r.parameter = f.bytes(), f.byte(), f.uint32()
		defined = r.grouping == groupingNone && r.parameter == 0 || r.grouping == groupingByDelimiter && r.parameter < 256 || r.grouping == groupingByLength
	case opPut, opPutReturningPrevious:
		r.key, r.value = f.bytes(), f.bytes()
		defined = true
	case opDelete, opDeleteReturningPrevious, opDeleteCredential, opDeleteProjectKeys:
		r.key = f.bytes()
		defined = true
	case opTransaction:
		defined = true
		for count := f.uint32(); count > 0 && f.whole; count-- {
			required := condition{key: f.bytes()}
			conditionByte := f.byte()
			required.absent, required.onRange, required.onValue = conditionByte == conditionAbsent, conditionByte == conditionRange, conditionByte == conditionValue
			if required.onRange {
				required.since, required.end = f.uint64(), f.bytes()
			} else {
				required.version = f.uint64()
			}
			if required.onValue {
				required.value = f.bytes()
			}
			defined = defined && conditionByte <= conditionValue && (conditionByte != conditionAbsent && !required.onValue || required.version == 0)
			r.conditions = append(r.conditions, required)
		}
		for count := f.uint32(); count > 0 && f.whole; count-- {
			change := effect{operation: f.byte(), key: f.bytes()}
			switch change.operation {
			case effectPut:
				change.value = f.bytes()
			case effectDelete:
			case effectAdd:
				change.amount = int64(f.uint64())
			default:
				defined = false
			}
			r.effects = append(r.effects, change)
		}
	case opLease:
		r.key, r.value, r.milliseconds = f.bytes(), f.bytes(), f.uint64()
		defined = r.milliseconds <= maxLeaseMilliseconds
	case opSetCredential:
		r.key, r.value = f.bytes(), f.bytes()
		defined = true
	case opSetCompressionDictionary:
		r.number, r.dictionary = f.uint32(), f.bytes()
		defined = true
	case opListCredentials, opSequence:
		defined = true
	case opStream:
		r.segment, r.offset, r.value = f.uint32(), f.uint64(), f.bytes()
		defined = len(r.value) == 0 || len(r.value) == 12
	case opStreamSynchronous:
		r.segment, r.offset, r.value = f.uint32(), f.uint64(), f.bytes()
		r.identity, r.storedSequence = f.take(identityBytes), f.uint64()
		defined = len(r.value) == 0 || len(r.value) == 12
	}
	return r, defined && f.whole && len(f.rest) == 0
}
