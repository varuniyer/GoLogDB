package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"gologdb/store"
)

// roleFile is the name of the file that marks a data directory as a follower's, and roleText is its content.
const (
	roleFile = "role"
	roleText = "follower\n"
)

// checkDirectoryRole checks the role of a data directory before the store opens it. A follower's directory holds
// the role file, a primary's directory holds none, and an empty directory becomes a follower's.
func checkDirectoryRole(data string, following bool) error {
	held, err := os.ReadFile(filepath.Join(data, roleFile))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil {
		if string(held) != roleText {
			return fmt.Errorf("%s holds %q, and a follower's role file holds %q", filepath.Join(data, roleFile), held, roleText)
		}
		if !following {
			return fmt.Errorf("%s is a follower's directory, so start the server with -follow, or run \"gologdb promote -data-directory %s\" to make it a primary's", data, data)
		}
		return nil
	}
	if !following {
		return nil
	}
	entries, err := os.ReadDir(data)
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		return fmt.Errorf("%s holds files and has no role file, so -follow takes an empty directory", data)
	}
	if err := writeSyncedFile(filepath.Join(data, roleFile), os.O_EXCL, []byte(roleText)); err != nil {
		return err
	}
	return syncDirectory(data)
}

// promoteRefusals returns each reason that promoting a follower at sequence may lose a write that a primary
// acknowledged. primary is the old primary's sequence and others are the other followers' sequences, where known.
func promoteRefusals(state synchronousState, found bool, sequence uint64, primary *uint64, others []uint64) (reasons []string) {
	switch {
	case !found:
		reasons = append(reasons, "the follower holds no "+synchronousStateFile+" file")
	case state.state != store.UpToDate:
		reasons = append(reasons, fmt.Sprintf("the primary last reported the follower as state %d, and state %d is up to date", state.state, store.UpToDate))
	case state.required == 0:
		reasons = append(reasons, "the primary's writes waited for no follower")
	}
	if primary != nil && sequence < *primary {
		reasons = append(reasons, fmt.Sprintf("the follower holds sequence %d and the old primary holds %d", sequence, *primary))
	}
	if found && state.required > 0 && state.counted > state.required {
		if missing := int(state.counted - state.required); len(others) < missing {
			reasons = append(reasons, fmt.Sprintf("the primary counted %d followers for %d, so %d other followers' sequences are needed and %d were given", state.counted, state.required, missing, len(others)))
		}
	}
	for _, other := range others {
		if other > sequence {
			reasons = append(reasons, fmt.Sprintf("another follower holds sequence %d, above this follower's %d", other, sequence))
		}
	}
	return reasons
}

// promoteCommand runs only while no server has the directory open, as the command's -data-directory flag states.
func promoteCommand(arguments []string) {
	flags := flag.NewFlagSet("promote", flag.ExitOnError)
	data := flags.String("data-directory", "", "The follower's data directory, which no server has open.")
	acceptLoss := flags.Bool("accept-loss", false, "Promote although the checks below find that an acknowledged write may be lost.")
	primarySequence := flags.String("primary-sequence", "", "The old primary's sequence number, which the follower must hold.")
	primaryData := flags.String("primary-data", "", "The old primary's directory, whose sequence number gologdb verify prints.")
	otherSequences := flags.String("other-sequences", "", "The other followers' sequence numbers, separated by commas.")
	flags.Parse(arguments)
	if *data == "" || flags.NArg() > 0 || (*primarySequence != "" && *primaryData != "") {
		flags.Usage()
		os.Exit(2)
	}
	held, err := os.ReadFile(filepath.Join(*data, roleFile))
	if err != nil || string(held) != roleText {
		log.Fatalf("%s holds no follower's role file, %v", *data, err)
	}
	state, found, err := readSynchronousState(*data)
	if err != nil {
		log.Fatal(err)
	}
	var primary *uint64
	if *primarySequence != "" {
		parsed, err := strconv.ParseUint(*primarySequence, 10, 64)
		if err != nil {
			log.Fatal("-primary-sequence: ", err)
		}
		primary = &parsed
	}
	if *primaryData != "" {
		summary, err := store.Verify(*primaryData)
		if err != nil {
			log.Fatal(err)
		}
		primary = &summary.Sequence
	}
	var others []uint64
	for _, text := range strings.Split(*otherSequences, ",") {
		if text == "" {
			continue
		}
		parsed, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			log.Fatal("-other-sequences: ", err)
		}
		others = append(others, parsed)
	}
	opened, err := store.Open(*data)
	if err != nil {
		log.Fatal(err)
	}
	position, err := opened.LogPosition()
	if err != nil {
		log.Fatal(err)
	}
	if err := opened.Close(); err != nil {
		log.Fatal(err)
	}
	if reasons := promoteRefusals(state, found, position.Sequence, primary, others); len(reasons) > 0 {
		for _, reason := range reasons {
			log.Print("An acknowledged write may be lost: ", reason, ".")
		}
		if !*acceptLoss {
			log.Fatal("promote stopped, and -accept-loss promotes anyway.")
		}
	}
	if err := os.Remove(filepath.Join(*data, roleFile)); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s is a primary's directory. Every commit above the follower's last sequence number is lost.\n", *data)
}

// readPasswordFile returns the password that a file holds up to its first line end. The file must be
// a regular file whose mode grants access to its owner alone.
func readPasswordFile(name string) (string, error) {
	fileInformation, err := os.Stat(name)
	if err != nil {
		return "", err
	}
	if !fileInformation.Mode().IsRegular() || fileInformation.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("%s must be a regular file with a mode of 0600 or tighter", name)
	}
	content, err := os.ReadFile(name)
	if err != nil {
		return "", err
	}
	password, _, _ := strings.Cut(string(content), "\n")
	if password = strings.TrimRight(password, "\r"); password == "" {
		return "", fmt.Errorf("%s holds no password in its first line", name)
	}
	return password, nil
}

// A follower copies a primary's log into its store. Its encryption is nil for a plain connection, which only a
// loopback address may carry, and primarySequence and primarySize record the primary's last stream reply.
// A synchronous follower sends operation 21 and records the state that the primary reports in its data directory.
type follower struct {
	server                       *server
	store                        *store.Store
	address                      string
	name                         string
	password                     string
	encryption                   *tls.Config
	primarySequence, primarySize atomic.Uint64
	synchronous                  bool
	identity                     []byte
	directory                    string
	reported                     synchronousState
	recorded                     bool
}

// newFollower makes the follower of a primary at address. A host outside the loopback addresses needs TLS, and
// followCertificateAuthorityFile names the file of the primary's certificate authority, which stands in for the system's.
func newFollower(server *server, opened *store.Store, address, name, password, followCertificateAuthorityFile string) (*follower, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	follower := &follower{server: server, store: opened, address: address, name: name, password: password}
	if hostAddress, err := netip.ParseAddr(host); err == nil && hostAddress.IsLoopback() && followCertificateAuthorityFile == "" {
		return follower, nil
	}
	follower.encryption = &tls.Config{ServerName: host}
	if followCertificateAuthorityFile != "" {
		certificateAuthorityFileContent, err := os.ReadFile(followCertificateAuthorityFile)
		if err != nil {
			return nil, err
		}
		follower.encryption.RootCAs = x509.NewCertPool()
		if !follower.encryption.RootCAs.AppendCertsFromPEM(certificateAuthorityFileContent) {
			return nil, fmt.Errorf("%s holds no certificate in PEM", followCertificateAuthorityFile)
		}
	}
	return follower, nil
}

// A fatalError is a failure that another connection cannot repair.
type fatalError struct{ error }

// run connects to the primary again after each failure of the connection, and returns only a fatalError or
// when ctx ends. It logs the follower's lag once a minute.
func (follower *follower) run(ctx context.Context) error {
	go func() {
		for ticker := time.NewTicker(time.Minute); ; {
			select {
			case <-ticker.C:
				position, err := follower.store.LogPosition()
				if err == nil {
					log.Printf("The follower is at sequence %d and size %d. The primary was at sequence %d and size %d at its last reply.",
						position.Sequence, position.Size, follower.primarySequence.Load(), follower.primarySize.Load())
				}
			case <-ctx.Done():
				ticker.Stop()
				return
			}
		}
	}()
	for backoff := time.Second; ctx.Err() == nil; backoff = min(2*backoff, 30*time.Second) {
		err := follower.connect(ctx)
		var fatal fatalError
		if errors.As(err, &fatal) {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		log.Printf("The follower's connection to %s ended: %v. It connects again in %v.", follower.address, err, backoff)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
		}
	}
	return nil
}

// connect runs one connection to the primary until it fails.
func (follower *follower) connect(ctx context.Context) error {
	socket, err := (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, "tcp", follower.address)
	if err != nil {
		return err
	}
	if follower.encryption != nil {
		socket = tls.Client(socket, follower.encryption)
	}
	defer socket.Close()
	stopped := make(chan struct{})
	defer close(stopped)
	go func() {
		select {
		case <-ctx.Done():
			socket.Close()
		case <-stopped:
		}
	}()
	reader := bufio.NewReaderSize(socket, 1<<20)
	call := func(body []byte, most uint32) ([]byte, error) {
		// A reply takes up to the primary's wait of 5 seconds and the time to send a chunk.
		socket.SetDeadline(time.Now().Add(2 * time.Minute))
		if _, err := socket.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...)); err != nil {
			return nil, err
		}
		reply, tooLarge, err := readFrame(reader, most, nil)
		if err == nil && (tooLarge || len(reply) == 0) {
			err = errors.New("the primary sent a reply that is empty or over its cap")
		}
		return reply, err
	}
	if reply, err := call(appendBytes(appendBytes([]byte{protocolVersion}, []byte(follower.name)), []byte(follower.password)), maxHelloBytes); err != nil {
		return err
	} else if reply[0] != statusOK {
		return fmt.Errorf("the primary answered the login with the status %d", reply[0])
	}
	for ctx.Err() == nil {
		position, err := follower.store.LogPosition()
		if err != nil {
			return fatalError{err}
		}
		received, err := follower.ask(call, position.Segment, uint64(position.Size), position.Tail)
		if err != nil {
			return err
		}
		switch received.state {
		case store.LogDiverged:
			return fatalError{fmt.Errorf("the follower holds %d bytes of segment %d at sequence %d, and the primary's segment %d holds %d bytes at sequence %d, which differ from a continuation of the follower's log",
				position.Size, position.Segment, position.Sequence, received.segment, received.size, received.sequence)}
		case store.LogSegmentGone:
			if received.segment <= position.Segment {
				return fatalError{fmt.Errorf("the primary's segment is %d, which is older than or equal to the follower's %d", received.segment, position.Segment)}
			}
			if err := follower.copySegment(ctx, call, received.segment); err != nil {
				return err
			}
		default:
			if len(received.data) == 0 {
				continue
			}
			if err := follower.store.AppendLog(received.data); err != nil {
				return fatalError{err}
			}
			if err := follower.store.WriteIndexIfDue(); err != nil {
				log.Print("An index file failed: ", err)
			}
			if err := follower.server.reloadCredentials(); err != nil {
				return fatalError{err}
			}
		}
	}
	return nil
}

// An answer is a stream reply. A reply to operation 21 also holds the synchronous state that the primary reports.
type answer struct {
	state       byte
	segment     uint32
	size        uint64
	sequence    uint64
	data        []byte
	synchronous synchronousState
}

// ask sends a stream request and reads the answer, and it records the primary's sequence and size.
func (follower *follower) ask(call func([]byte, uint32) ([]byte, error), segment uint32, offset uint64, tail []byte) (answer, error) {
	body := streamRequest(segment, offset, tail)
	var stored uint64
	if follower.synchronous {
		// The stored log stays the old segment's until a segment copy finishes, so a segment copy's offsets claim nothing.
		position, err := follower.store.LogPosition()
		if err != nil {
			return answer{}, fatalError{err}
		}
		stored = position.Sequence
		body = synchronousStreamRequest(segment, offset, tail, follower.identity, stored)
	}
	reply, err := call(body, maxStreamReplyBytes)
	if err != nil {
		return answer{}, err
	}
	if reply[0] != statusOK {
		return answer{}, fmt.Errorf("the primary answered the stream request with the status %d", reply[0])
	}
	parsed := fields{rest: reply[1:], whole: true}
	received := answer{state: parsed.byte(), segment: parsed.uint32(), size: parsed.uint64(), sequence: parsed.uint64()}
	received.data = parsed.bytes()
	if follower.synchronous {
		received.synchronous = synchronousState{state: parsed.byte(), required: parsed.uint32(), counted: parsed.uint32(), sequence: stored}
	}
	if !parsed.whole || len(parsed.rest) > 0 || received.state > store.LogDiverged || received.synchronous.state > store.UpToDate {
		return answer{}, errors.New("the primary sent a stream reply of another shape than the protocol's")
	}
	if follower.synchronous {
		follower.record(received.synchronous)
	}
	follower.primarySequence.Store(received.sequence)
	follower.primarySize.Store(received.size)
	return received, nil
}

// record writes the state that the primary reported to the synchronous state file when it differs from the file's.
// A failed write is logged, because the file only informs a later promotion.
func (follower *follower) record(state synchronousState) {
	if follower.recorded && state.state == follower.reported.state && state.required == follower.reported.required && state.counted == follower.reported.counted {
		return
	}
	if err := writeSynchronousState(follower.directory, state); err != nil {
		log.Print("The follower failed to write ", synchronousStateFile, ": ", err)
		return
	}
	follower.reported, follower.recorded = state, true
}

// copySegment receives the primary's segment from its start into a segment copy and swaps it in at the first
// marker. It returns to the caller when the primary compacts again, which starts the segment copy over.
func (follower *follower) copySegment(ctx context.Context, call func([]byte, uint32) ([]byte, error), segment uint32) error {
	segmentCopy, err := follower.store.BeginSegmentCopy(segment)
	if err != nil {
		return fatalError{err}
	}
	for !segmentCopy.Complete() && ctx.Err() == nil {
		_, size, tail := segmentCopy.Position()
		received, err := follower.ask(call, segment, uint64(size), tail)
		if err != nil {
			segmentCopy.Abort()
			return err
		}
		if received.state != store.LogData || len(received.data) == 0 {
			segmentCopy.Abort()
			if received.state == store.LogSegmentGone {
				return nil
			}
			return fatalError{fmt.Errorf("the primary's segment %d answered state %d with %d bytes before its first marker", segment, received.state, len(received.data))}
		}
		if err := segmentCopy.Append(received.data); err != nil {
			segmentCopy.Abort()
			return fatalError{err}
		}
	}
	if !segmentCopy.Complete() {
		segmentCopy.Abort()
		return ctx.Err()
	}
	if err := segmentCopy.Finish(); err != nil {
		return fatalError{err}
	}
	return follower.server.reloadCredentials()
}
