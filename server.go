package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"GoLogDB/store"
)

// These are the server's limits. A frame's length counts its body.
const (
	maxConnections            = 4096
	authenticationDeadline    = 10 * time.Second
	defaultStallTimeout       = 10 * time.Second
	idleTimeout               = 5 * time.Minute
	maxHelloBytes             = 4096
	maxRequestBytes           = 64 << 20
	maxReplyBytes             = 8 << 20
	streamChunkBytes          = 8 << 20
	streamWait                = 5 * time.Second
	replicaLiveness           = 10 * time.Second
	defaultSynchronousTimeout = 10 * time.Second
	concurrentStreamReads     = 4
	maxStreamReplyBytes       = 128 << 20
	scanPage                  = 1024
	maxKeptFrameBytes         = 64 << 10
	largeBytes                = 256 << 10
	semaphoreBytes            = 128 << 20
	deletedKeysPerCommit      = 4096
	maxRangeDeleteKeys        = 100_000
	maxKeyConditions          = 10_000
	maxRangeConditions        = 16
)

// limits holds the limits that a test lowers on its own server.
type limits struct {
	maxConnections         int
	authenticationDeadline time.Duration
	idleTimeout            time.Duration
	groupBytes             int
	returnedBytes          int
	streamChunkBytes       int
	streamWait             time.Duration
	failCommit             func() bool
	replicaLiveness        time.Duration
	synchronousTimeout     time.Duration
	stallTimeout           time.Duration
}

// A server serves one store. administering serializes the administrative requests, so the
// store's credentials and the credentials in memory change in one order. streamReads holds a slot for each stream
// request that reads the log, so at most concurrentStreamReads chunks are in memory. The semaphores bound large requests and replies.
type server struct {
	limits           limits
	store            *store.Store
	pending          chan *submission
	credentials      credentials
	administering    chan struct{}
	replica          bool
	streamReads      chan struct{}
	requestSemaphore byteSemaphore
	replySemaphore   byteSemaphore
	acknowledgments  atomic.Pointer[store.Acknowledgments]
	connections      atomic.Uint64
}

// newServer loads each project's credential from the store.
func newServer(opened *store.Store, admin *passwordCheck, adminNetworks []netip.Prefix) (*server, error) {
	unknown, err := hashPassword(string(randomBytes(16)))
	if err != nil {
		return nil, err
	}
	unknownCheck, err := readPasswordHash(unknown)
	if err != nil {
		return nil, err
	}
	server := &server{limits: limits{maxConnections, authenticationDeadline, idleTimeout, groupBytes, returnedBytes, streamChunkBytes, streamWait, nil, replicaLiveness, defaultSynchronousTimeout, defaultStallTimeout}, store: opened,
		requestSemaphore: newByteSemaphore(semaphoreBytes), replySemaphore: newByteSemaphore(semaphoreBytes),
		pending: make(chan *submission, maxConnections), administering: make(chan struct{}, 1), streamReads: make(chan struct{}, concurrentStreamReads),
		credentials: credentials{projects: map[string]*credential{}, admin: newCredential(nil, admin, ""), adminNetworks: adminNetworks, unknown: unknownCheck}}
	return server, server.reloadCredentials()
}

// reloadCredentials makes the projects' credentials in memory equal the hashes that the store holds. A
// credential whose hash is unchanged stays, with its connections.
func (server *server) reloadCredentials() error {
	var stored map[string]string
	err := server.store.View(func(reader store.Reader) error {
		entries, _, err := reader.Scan(store.Range{Prefix: []byte(credentialKeyStart)}, false, math.MaxInt)
		stored = map[string]string{}
		for _, entry := range entries {
			stored[string(entry.Key[len(credentialKeyStart):])] = string(entry.Value)
		}
		return err
	})
	if err != nil {
		return err
	}
	server.credentials.changing.Lock()
	held := maps.Clone(server.credentials.projects)
	server.credentials.changing.Unlock()
	for name, hash := range stored {
		if earlier, found := held[name]; found && earlier.hash == hash {
			continue
		}
		check, err := readPasswordHash(hash)
		if err != nil {
			return fmt.Errorf("the stored credential of %s: %w", name, err)
		}
		server.credentials.replace(name, newCredential(projectPrefix(name), check, hash))
	}
	for name := range held {
		if _, found := stored[name]; !found {
			server.credentials.replace(name, nil)
		}
	}
	return nil
}

// admitReplication makes the replication credential, which logs in from networks. It stops when a project
// already has the name.
func (server *server) admitReplication(check *passwordCheck, networks []netip.Prefix) error {
	server.credentials.changing.Lock()
	defer server.credentials.changing.Unlock()
	if _, held := server.credentials.projects[replicationName]; held {
		return fmt.Errorf("a project is named %s, which the replication credential takes, so delete the project's credential first", replicationName)
	}
	server.credentials.replication, server.credentials.replicationNetworks = newCredential(nil, check, ""), networks
	return nil
}

// committed returns the sequence number of the store's last commit.
func (server *server) committed() (sequence uint64, err error) {
	err = server.store.View(func(reader store.Reader) error { sequence = reader.CommittedSequence(); return nil })
	return sequence, err
}

// waitForReplicas makes the server answer a write only after required replicas hold it.
func (server *server) waitForReplicas(required int) {
	server.acknowledgments.Store(store.NewAcknowledgments(required, server.limits.replicaLiveness, time.Now))
}

// logReplicas logs the replicas that the primary counts once a minute, beside the replica's own lag line.
func (server *server) logReplicas() {
	for range time.Tick(time.Minute) {
		acknowledgments := server.acknowledgments.Load()
		log.Printf("%d of the %d replicas that writes wait for are up to date, and the replicas reported the sequence numbers %v.",
			acknowledgments.CountUpToDate(), acknowledgments.Required(), acknowledgments.Sequences())
	}
}

// submit queues a submission and waits for its commit, and with synchronous replicas it answers the status Too Few
// Replicas before the commit when fewer than the required replicas are up to date, and the status Unconfirmed after it
// when the required replicas do not confirm the commit within the timeout.
func (server *server) submit(submitted *submission) {
	acknowledgments := server.acknowledgments.Load()
	if acknowledgments != nil && !acknowledgments.HasEnoughReplicas() {
		for _, queued := range submitted.writes {
			queued.reply = []byte{statusTooFewReplicas}
		}
		return
	}
	server.pending <- submitted
	<-submitted.done
	if acknowledgments == nil || !slices.ContainsFunc(submitted.writes, func(queued *write) bool { return queued.reply[0] == statusOK }) {
		return
	}
	if !acknowledgments.Wait(submitted.through, server.limits.synchronousTimeout) {
		for _, queued := range submitted.writes {
			if queued.reply[0] == statusOK {
				queued.reply = binary.BigEndian.AppendUint64([]byte{statusUnconfirmed}, submitted.through)
			}
		}
	}
}

// projectPrefix returns the prefix of a project, which starts each of its stored keys. A name
// holds only bytes other than zero, so the keys of two projects start differently.
func projectPrefix(name string) []byte { return []byte(projectKeyStart + name + "\x00") }

// stored returns the stored key of a key that a request names.
func (credential *credential) stored(key []byte) []byte {
	return slices.Concat(credential.prefix, key)
}

// storedRange returns the stored keys that start and end a project's range. The prefix ends in a zero
// byte, so raising that byte to 1 gives the end of an empty end key, above every key of the project.
func (credential *credential) storedRange(start, end []byte) (storedStart, storedEnd []byte) {
	if len(end) == 0 {
		return credential.stored(start), append(slices.Clone(credential.prefix[:len(credential.prefix)-1]), 1)
	}
	return credential.stored(start), credential.stored(end)
}

// serve starts the committer and accepts connections without end. At maxConnections it accepts
// the next one only once a connection ends.
func (server *server) serve(listener net.Listener) error {
	go server.commitGroups()
	open := make(chan struct{}, server.limits.maxConnections)
	for {
		open <- struct{}{}
		socket, err := listener.Accept()
		if err != nil {
			return err
		}
		go func() {
			server.serveConnection(socket)
			socket.Close()
			<-open
		}()
	}
}

// readFrame reads one frame's body when its length is within most, as the bytes arrive, and tooLarge
// reports a longer length. With frame, a read request's frame of at most maxKeptFrameBytes lands in
// frame's buffer, and its body stays valid until the next call with the same frame.
func readFrame(reader *bufio.Reader, most uint32, frame *[]byte) (body []byte, tooLarge bool, err error) {
	var header [4]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return nil, false, err
	}
	length := binary.BigEndian.Uint32(header[:])
	if length > most {
		return nil, true, nil
	}
	if frame != nil && length > 0 && length <= maxKeptFrameBytes {
		// A frame of at least one byte holds its operation, so Peek waits for it.
		if first, peekErr := reader.Peek(1); peekErr == nil && isRead(first[0]) {
			if cap(*frame) < int(length) {
				*frame = make([]byte, max(length, 512))
			}
			body = (*frame)[:length]
			_, err = io.ReadFull(reader, body)
			return body, false, err
		}
	}
	body, err = io.ReadAll(io.LimitReader(reader, int64(length)))
	if err == nil && len(body) < int(length) {
		err = io.ErrUnexpectedEOF
	}
	return body, false, err
}

// serveConnection reads the first frame, which logs a credential in, and then answers each
// request frame with one reply frame, in the order of the requests.
func (server *server) serveConnection(socket net.Conn) {
	reader, writer := bufio.NewReaderSize(socket, 64<<10), bufio.NewWriterSize(socket, 64<<10)
	var length [4]byte
	send := func(reply []byte) {
		binary.BigEndian.PutUint32(length[:], uint32(len(reply)))
		writer.Write(length[:])
		writer.Write(reply)
	}
	// replies is the buffer that the next read's reply starts in. send copies a reply or writes it
	// out before it returns, so a reply that send has taken holds nothing that anyone keeps.
	var replies []byte
	socket.SetDeadline(time.Now().Add(server.limits.authenticationDeadline))
	hello, tooLarge, err := readFrame(reader, maxHelloBytes, nil)
	if err != nil {
		return
	}
	frameFields := fields{rest: hello, whole: true}
	version, name, password := frameFields.byte(), frameFields.bytes(), frameFields.bytes()
	var from *credential
	switch {
	case tooLarge:
		send([]byte{statusTooLarge})
	case len(hello) > 0 && version != protocolVersion:
		send([]byte{statusUnsupportedVersion, protocolVersion})
	case !frameFields.whole || len(frameFields.rest) > 0:
		send([]byte{statusMalformed})
	default:
		var accepted bool
		if from, accepted = server.credentials.login(string(name), string(password), socket); accepted {
			defer func() {
				server.credentials.changing.Lock()
				delete(from.connections, socket)
				server.credentials.changing.Unlock()
			}()
			send([]byte{statusOK})
		} else {
			send([]byte{statusAuthenticationFailed})
		}
	}
	if writer.Flush() != nil || from == nil {
		return
	}
	// connectedReplica is the replica that this connection reports for, which the acknowledgments forget when the connection ends.
	connectedReplica := replicaConnection{connection: server.connections.Add(1)}
	defer connectedReplica.leave(server)
	// held is a frame that was read behind the writes of a submission and waits for their replies.
	var held *incoming
	var frame []byte
	for {
		socket.SetDeadline(time.Now().Add(server.limits.idleTimeout))
		next := held
		if held = nil; next == nil {
			next = server.readWithinSemaphore(socket, reader, &frame)
		}
		if next.status != statusOK {
			// The frames after this one cannot be found, so the connection ends with this reply.
			send([]byte{next.status})
		}
		if next.err != nil || next.status != statusOK {
			server.requestSemaphore.release(next.units)
			writer.Flush()
			return
		}
		incomingRequest := &next.request
		administrative := incomingRequest.operation >= operationSetCredential && !isStream(incomingRequest.operation)
		switch {
		case isStream(incomingRequest.operation) && from == server.credentials.replication:
			send(server.stream(incomingRequest, &connectedReplica))
		case isStream(incomingRequest.operation) || from == server.credentials.replication || administrative != (from == server.credentials.admin):
			send([]byte{statusForbidden})
		case server.replica && !isRead(incomingRequest.operation):
			send([]byte{statusReplica})
		case administrative:
			send(server.administer(incomingRequest, from))
		case isRead(incomingRequest.operation):
			// The size of a scan or multi-get reply is known only once it is built, so it takes the cap's units first.
			units := 0
			if operation := incomingRequest.operation; operation == operationMultiGet || operation == operationScan || operation == operationRangeScan {
				units = server.replySemaphore.acquire(maxReplyBytes)
			}
			reply := server.read(incomingRequest, from, replies[:0])
			if len(reply) <= largeBytes {
				server.replySemaphore.release(units)
				send(reply)
			} else {
				keptUnits := min(units, unitsFor(len(reply)))
				server.replySemaphore.release(units - keptUnits)
				binary.BigEndian.PutUint32(length[:], uint32(len(reply)))
				writer.Write(length[:])
				err := writer.Flush()
				if err == nil {
					err = server.transfer(socket.SetWriteDeadline, socket.Write, reply)
				}
				server.replySemaphore.release(keptUnits)
				if err != nil {
					return
				}
				socket.SetDeadline(time.Now().Add(server.limits.idleTimeout))
			}
			if cap(reply) <= largeBytes {
				replies = reply
			} else {
				replies = nil
			}
		case isWrite(incomingRequest.operation):
			// The writes that are whole in the reader's buffer behind this one join its submission, up
			// to the next frame of another type.
			submitted := &submission{writes: []*write{{request: *incomingRequest, from: from}}, size: next.size, done: make(chan struct{})}
			for {
				header, err := reader.Peek(min(4, reader.Buffered()))
				if err != nil || len(header) < 4 || uint64(binary.BigEndian.Uint32(header)) > uint64(reader.Buffered()-4) {
					break
				}
				held = readRequest(reader, &frame)
				if held.err != nil || held.status != statusOK || !isWrite(held.request.operation) {
					break
				}
				submitted.writes = append(submitted.writes, &write{request: held.request, from: from})
				submitted.size += held.size
				held = nil
			}
			server.submit(submitted)
			for _, queued := range submitted.writes {
				send(queued.reply)
			}
		}
		server.requestSemaphore.release(next.units)
		if held == nil && reader.Buffered() == 0 && writer.Flush() != nil {
			return
		}
	}
}

// An incoming is a request frame as it arrived. A status other than statusOK is the reply to a frame that is
// too large or outside the protocol, err is a failed read, and units is what the frame holds of the request semaphore.
type incoming struct {
	request request
	size    int
	status  byte
	err     error
	units   int
}

// transfer moves content in pieces of one semaphoreUnit, each of which must finish within the stall timeout.
func (server *server) transfer(setDeadline func(time.Time) error, move func([]byte) (int, error), content []byte) error {
	for len(content) > 0 {
		piece := content[:min(len(content), semaphoreUnit)]
		if err := setDeadline(time.Now().Add(server.limits.stallTimeout)); err != nil {
			return err
		}
		if _, err := move(piece); err != nil {
			return err
		}
		content = content[len(piece):]
	}
	return nil
}

// readWithinSemaphore reads the next request. A frame over largeBytes takes its length from the request
// semaphore once that many of its bytes arrived, and then arrives under the stall timeout.
func (server *server) readWithinSemaphore(socket net.Conn, reader *bufio.Reader, frame *[]byte) *incoming {
	header, err := reader.Peek(4)
	if err != nil {
		return &incoming{err: err}
	}
	length := binary.BigEndian.Uint32(header)
	if length <= largeBytes || length > maxRequestBytes {
		return readRequest(reader, frame)
	}
	reader.Discard(4)
	first, err := io.ReadAll(io.LimitReader(reader, largeBytes))
	if err == nil && len(first) < largeBytes {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return &incoming{err: err}
	}
	units := server.requestSemaphore.acquire(int(length))
	body := make([]byte, length)
	if err := server.transfer(socket.SetReadDeadline, func(piece []byte) (int, error) { return io.ReadFull(reader, piece) }, body[copy(body, first):]); err != nil {
		return &incoming{err: err, units: units}
	}
	socket.SetDeadline(time.Now().Add(server.limits.idleTimeout))
	decoded := incomingFromBody(body)
	decoded.units = units
	return decoded
}

func readRequest(reader *bufio.Reader, frame *[]byte) *incoming {
	body, tooLarge, err := readFrame(reader, maxRequestBytes, frame)
	if err != nil {
		return &incoming{err: err}
	}
	if tooLarge {
		return &incoming{status: statusTooLarge}
	}
	return incomingFromBody(body)
}

func incomingFromBody(body []byte) *incoming {
	decoded, defined := decodeRequest(body)
	if !defined {
		return &incoming{status: statusMalformed}
	}
	return &incoming{request: decoded, size: len(body)}
}

// read answers a request that changes nothing, from one state of the store.
// The reply starts in the buffer that the caller passes, which it may extend.
func (server *server) read(incomingRequest *request, from *credential, buffer []byte) (reply []byte) {
	reply = append(buffer, statusOK)
	err := server.store.View(func(reader store.Reader) error {
		switch incomingRequest.operation {
		case operationGet:
			if incomingRequest.flags&flagKeysOnly != 0 {
				// A keys-only scan from the key answers from the index, and the key sorts first under itself.
				entries, _, _ := reader.Scan(store.Range{Prefix: from.stored(incomingRequest.key)}, true, 1)
				if len(entries) == 0 || len(entries[0].Key) != len(from.prefix)+len(incomingRequest.key) {
					reply = append(reply, 0)
				} else {
					reply = append(binary.BigEndian.AppendUint64(append(reply, 1), entries[0].Version), 0)
				}
				return nil
			}
			// The reply is the status, the found flag, the version, the value flag, and the value, whose
			// length and version come after the read.
			start := len(reply)
			reply = append(reply, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0)
			extended, version, found, err := reader.AppendValueIfVersionDiffers(reply, from.stored(incomingRequest.key), incomingRequest.version)
			switch {
			case !found || err != nil:
				reply = append(reply[:start], 0)
				return err
			case version == incomingRequest.version:
				reply = append(reply[:start+9], 0)
				binary.BigEndian.PutUint64(reply[start+1:], version)
			default:
				reply = extended
				binary.BigEndian.PutUint64(reply[start+1:], version)
				binary.BigEndian.PutUint32(reply[start+10:], uint32(len(reply)-start-14))
			}
		case operationMultiGet:
			// The reply is the status, the flag that more keys remain, the count, and the answers.
			start := len(reply)
			reply = append(reply, 0, 0, 0, 0, 0)
			answered := 0
			for ; answered < len(incomingRequest.keys) && (answered == 0 || len(reply)-start < maxReplyBytes); answered++ {
				answerAt := len(reply)
				reply = append(reply, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
				extended, version, found, err := reader.AppendValue(reply, from.stored(incomingRequest.keys[answered]))
				if err != nil {
					return err
				}
				if found {
					reply = extended
					binary.BigEndian.PutUint64(reply[answerAt+1:], version)
					binary.BigEndian.PutUint32(reply[answerAt+9:], uint32(len(reply)-answerAt-13))
				} else {
					reply = append(reply[:answerAt], 0)
				}
			}
			reply[start] = asByte(answered < len(incomingRequest.keys))
			binary.BigEndian.PutUint32(reply[start+1:], uint32(answered))
		case operationScan, operationRangeScan:
			selected := store.Range{Reverse: incomingRequest.flags&flagReverse != 0, Resume: incomingRequest.flags&flagResume != 0}
			if incomingRequest.operation == operationScan {
				selected.Prefix = from.stored(incomingRequest.key)
			} else {
				selected.Start, selected.End = from.storedRange(incomingRequest.key, incomingRequest.end)
				selected.HasEnd = true
				reply = binary.BigEndian.AppendUint64(reply, reader.CommittedSequence())
			}
			if selected.Resume {
				selected.After = from.stored(incomingRequest.after)
			}
			// The reply is the status, the flag that more keys remain, the count, and the listed entries.
			start := len(reply)
			reply = append(reply, 0, 0, 0, 0, 0)
			count, more := uint32(0), true
			for more && len(reply)-start < maxReplyBytes && count < incomingRequest.limit {
				// The keys come from the index a page at a time, and each value is read only while
				// the reply has room.
				entries, following, err := reader.Scan(selected, true, min(scanPage, int(incomingRequest.limit-count)))
				if err != nil {
					return err
				}
				more = following
				for _, entry := range entries {
					if len(reply)-start >= maxReplyBytes {
						more = true
						break
					}
					reply = binary.BigEndian.AppendUint64(appendBytes(reply, entry.Key[len(from.prefix):]), entry.Version)
					if incomingRequest.flags&flagKeysOnly == 0 {
						valueAt := len(reply)
						reply = append(reply, 0, 0, 0, 0)
						extended, _, _, err := reader.AppendValue(reply, entry.Key)
						if err != nil {
							return err
						}
						reply = extended
						binary.BigEndian.PutUint32(reply[valueAt:], uint32(len(reply)-valueAt-4))
					}
					count++
					selected.Resume, selected.After = true, entry.Key
				}
			}
			if incomingRequest.limit == 0 {
				// A scan of at most zero keys still reports whether its range holds a key.
				_, more, _ = reader.Scan(selected, true, 0)
			}
			reply[start] = asByte(more)
			binary.BigEndian.PutUint32(reply[start+1:], count)
		case operationSequence:
			reply = binary.BigEndian.AppendUint64(reply, reader.CommittedSequence())
		case operationCount:
			prefix := from.stored(incomingRequest.key)
			var groups []store.PrefixCount
			switch incomingRequest.grouping {
			case groupingNone:
				reply = binary.BigEndian.AppendUint64(reply, uint64(reader.Count(prefix)))
				return nil
			case groupingByDelimiter:
				groups = reader.CountByDelimiter(prefix, byte(incomingRequest.parameter))
			case groupingByLength:
				groups = reader.CountByLength(prefix, len(from.prefix)+int(incomingRequest.parameter))
			}
			reply = binary.BigEndian.AppendUint32(reply, uint32(len(groups)))
			for _, group := range groups {
				reply = binary.BigEndian.AppendUint64(appendBytes(reply, group.Key[len(from.prefix):]), uint64(group.Count))
			}
		}
		return nil
	})
	if err != nil {
		return refusal(err)
	}
	return reply
}

// administer answers a request of the administrative credential.
func (server *server) administer(incomingRequest *request, from *credential) []byte {
	server.administering <- struct{}{}
	defer func() { <-server.administering }()
	commit := func(changed request) []byte {
		submitted := &submission{writes: []*write{{request: changed, from: from}}, size: 1, done: make(chan struct{})}
		server.submit(submitted)
		return submitted.writes[0].reply
	}
	if incomingRequest.operation == operationSetCompressionDictionary {
		if reply := commit(*incomingRequest); reply[0] != statusOK {
			return reply
		}
		return []byte{statusOK}
	}
	name := string(incomingRequest.key)
	valid := len(name) >= 1 && len(name) <= 64 && name != adminName && name != replicationName
	for _, character := range name {
		valid = valid && (character >= 'a' && character <= 'z' || character >= '0' && character <= '9' || strings.ContainsRune("._-", character))
	}
	if incomingRequest.operation != operationListCredentials && !valid {
		return append([]byte{statusInvalid}, "A project's name is 1 to 64 of the characters a to z, 0 to 9, '.', '_', and '-', and another name than admin and replication."...)
	}
	server.credentials.changing.Lock()
	_, held := server.credentials.projects[name]
	names := slices.Sorted(maps.Keys(server.credentials.projects))
	server.credentials.changing.Unlock()
	switch incomingRequest.operation {
	case operationSetCredential:
		hash, err := hashPassword(string(incomingRequest.value))
		if err != nil {
			return refusal(err)
		}
		check, err := readPasswordHash(hash)
		if err != nil {
			return refusal(err)
		}
		if reply := commit(request{operation: operationSetCredential, key: []byte(credentialKeyStart + name), value: []byte(hash)}); reply[0] != statusOK {
			return reply
		}
		server.credentials.replace(name, newCredential(projectPrefix(name), check, hash))
	case operationDeleteCredential:
		if reply := commit(request{operation: operationDeleteCredential, key: []byte(credentialKeyStart + name)}); reply[0] != statusOK {
			return reply
		}
		server.credentials.replace(name, nil)
		return []byte{statusOK, asByte(held)}
	case operationListCredentials:
		reply := binary.BigEndian.AppendUint32([]byte{statusOK}, uint32(len(names)))
		for _, listed := range names {
			reply = appendBytes(reply, []byte(listed))
		}
		return reply
	case operationDeleteProjectKeys:
		if held {
			return append([]byte{statusInvalid}, "The project's credential exists, and its keys are deleted after its credential."...)
		}
		deleted := uint64(0)
		for {
			reply := commit(request{operation: operationDeleteProjectKeys, key: []byte(name)})
			if reply[0] != statusOK {
				return reply
			}
			// The reply holds the sequence number, the number deleted, and the more byte.
			deleted += binary.BigEndian.Uint64(reply[9:])
			if reply[17] == 0 {
				return binary.BigEndian.AppendUint64([]byte{statusOK}, deleted)
			}
		}
	}
	return []byte{statusOK}
}
