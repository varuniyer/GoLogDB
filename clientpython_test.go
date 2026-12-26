package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"

	"GoLogDB/client"
)

// The types below are the lines that clients/python/runner.py reads and writes.
type runnerCondition struct {
	Kind     string  `json:"kind"`
	Key      []byte  `json:"key,omitempty"`
	End      *[]byte `json:"end,omitempty"`
	Value    []byte  `json:"value,omitempty"`
	Version  uint64  `json:"version,omitempty"`
	Sequence uint64  `json:"sequence,omitempty"`
}

type runnerEffect struct {
	Kind   string `json:"kind"`
	Key    []byte `json:"key,omitempty"`
	Value  []byte `json:"value,omitempty"`
	Amount int64  `json:"amount,omitempty"`
}

type runnerEntry struct {
	Key     []byte `json:"key"`
	Value   []byte `json:"value"`
	Version uint64 `json:"version"`
}

// entry returns the Entry, whose value the Python client states as null when the reply left it out.
func (entry *runnerEntry) entry() *client.Entry {
	if entry == nil {
		return nil
	}
	return &client.Entry{Key: entry.Key, Value: entry.Value, Version: entry.Version, HasValue: entry.Value != nil}
}

type runnerPair struct {
	Key   []byte `json:"key,omitempty"`
	Value []byte `json:"value,omitempty"`
}

type runnerRequest struct {
	Op                       string            `json:"op"`
	InReadSet                bool              `json:"in_read_set,omitempty"`
	Host                     string            `json:"host,omitempty"`
	Port                     int               `json:"port,omitempty"`
	Name                     string            `json:"name,omitempty"`
	Password                 string            `json:"password,omitempty"`
	CertificateAuthorityFile string            `json:"certificate_authority_file,omitempty"`
	Key                      []byte            `json:"key,omitempty"`
	Value                    []byte            `json:"value,omitempty"`
	End                      *[]byte           `json:"end,omitempty"`
	Keys                     [][]byte          `json:"keys,omitempty"`
	Pairs                    []runnerPair      `json:"pairs,omitempty"`
	Conditions               []runnerCondition `json:"conditions,omitempty"`
	Effects                  []runnerEffect    `json:"effects,omitempty"`
	Ranged                   bool              `json:"ranged,omitempty"`
	Reverse                  bool              `json:"reverse,omitempty"`
	KeysOnly                 bool              `json:"keys_only,omitempty"`
	Limit                    *uint32           `json:"limit,omitempty"`
	CheckReads               bool              `json:"check_reads,omitempty"`
	Version                  uint64            `json:"version,omitempty"`
	Handle                   int               `json:"handle,omitempty"`
	Delimiter                byte              `json:"delimiter,omitempty"`
	Length                   uint32            `json:"length,omitempty"`
	Attempts                 int               `json:"attempts,omitempty"`
	Amount                   int64             `json:"amount,omitempty"`
	Milliseconds             uint64            `json:"milliseconds,omitempty"`
	DictionaryNumber         uint32            `json:"dictionary_number,omitempty"`
	Cause                    string            `json:"cause,omitempty"`
	Message                  string            `json:"message,omitempty"`
}

type runnerReply struct {
	Error    string         `json:"error"`
	Message  string         `json:"message"`
	Status   byte           `json:"status"`
	Sequence uint64         `json:"sequence"`
	Attempt  bool           `json:"attempt"`
	Found    bool           `json:"found"`
	Version  uint64         `json:"version"`
	Handle   int            `json:"handle"`
	Count    uint64         `json:"count"`
	Expiry   uint64         `json:"expiry"`
	Entries  []*runnerEntry `json:"entries"`
	Groups   []client.Group `json:"groups"`
	Versions []uint64       `json:"versions"`
	Sums     []int64        `json:"sums"`
	Names    []string       `json:"names"`
}

func (reply runnerReply) failure() error {
	server := client.ServerError{Status: reply.Status, Text: reply.Message}
	switch reply.Error {
	case "":
		return nil
	case "server":
		return &server
	case "too_few_replicas":
		return &client.TooFewReplicas{ServerError: server}
	case "unconfirmed":
		return &client.UnconfirmedWrite{ServerError: server, Sequence: reply.Sequence}
	case "read_set_changed":
		return client.ErrReadSetChanged
	case "certificate":
		return &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
	}
	return errors.New(reply.Message)
}

// A runner is one Python process, which holds one connection.
type runner struct {
	t        *testing.T
	requests *json.Encoder
	replies  *json.Decoder
}

func (b *runner) send(request runnerRequest) {
	if err := b.requests.Encode(request); err != nil {
		b.t.Error(err)
	}
}

func (b *runner) receive() runnerReply {
	var reply runnerReply
	if err := b.replies.Decode(&reply); err != nil {
		b.t.Error("the runner ended: ", err)
		reply.Error, reply.Message = "runner", err.Error()
	}
	return reply
}

func (b *runner) call(request runnerRequest) (runnerReply, error) {
	b.send(request)
	reply := b.receive()
	return reply, reply.failure()
}

// pythonReads is the Python client's connection, or its read set when inReadSet is set.
type pythonReads struct {
	runner    *runner
	inReadSet bool
}

func (p pythonReads) call(request runnerRequest) (runnerReply, error) {
	request.InReadSet = p.inReadSet
	return p.runner.call(request)
}

func (p pythonReads) Get(key []byte) (client.Entry, bool, error) {
	return entryReply(p.call(runnerRequest{Op: "get", Key: key}))
}

func entryReply(reply runnerReply, err error) (client.Entry, bool, error) {
	if err != nil || !reply.Found {
		return client.Entry{}, false, err
	}
	return *reply.Entries[0].entry(), true, nil
}

func (p pythonReads) Version(key []byte) (uint64, bool, error) {
	reply, err := p.call(runnerRequest{Op: "version", Key: key})
	return reply.Version, reply.Found, err
}

func (p pythonReads) MultiGet(keys [][]byte) ([]*client.Entry, error) {
	reply, err := p.call(runnerRequest{Op: "multi_get", Keys: keys})
	var entries []*client.Entry
	for _, entry := range reply.Entries {
		entries = append(entries, entry.entry())
	}
	return entries, err
}

func (p pythonReads) Count(prefix []byte) (uint64, error) {
	reply, err := p.call(runnerRequest{Op: "count", Key: prefix})
	return reply.Count, err
}

func (p pythonReads) CountByDelimiter(prefix []byte, delimiter byte) ([]client.Group, error) {
	reply, err := p.call(runnerRequest{Op: "count_by_delimiter", Key: prefix, Delimiter: delimiter})
	return reply.Groups, err
}

func (p pythonReads) CountByLength(prefix []byte, length uint32) ([]client.Group, error) {
	reply, err := p.call(runnerRequest{Op: "count_by_length", Key: prefix, Length: length})
	return reply.Groups, err
}

func (p pythonReads) open(t *testing.T, call scanCall) scanner {
	t.Helper()
	request := runnerRequest{Op: "open_scan", Ranged: call.ranged, Key: call.from, End: call.end,
		Reverse: call.options.Reverse, KeysOnly: call.options.KeysOnly}
	request.Limit = call.options.Limit
	opened, err := p.call(request)
	if err != nil {
		t.Fatal(err)
	}
	return func(limit int) ([]client.Entry, error) {
		request := runnerRequest{Op: "take", Handle: opened.Handle}
		if limit > 0 {
			most := uint32(limit)
			request.Limit = &most
		}
		reply, err := p.call(request)
		var taken []client.Entry
		for _, entry := range reply.Entries {
			taken = append(taken, *entry.entry())
		}
		return taken, err
	}
}

type pythonClient struct{ pythonReads }

func dialPythonClient(t *testing.T, address, certificateAuthorityFile, name, password string) (clientUnderTest, error) {
	t.Helper()
	process := exec.Command(os.Getenv("GOLOGDB_PYTHON"), "clients/python/runner.py")
	process.Stderr = os.Stderr
	input, err := process.StdinPipe()
	if err != nil {
		return nil, err
	}
	output, err := process.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := process.Start(); err != nil {
		return nil, err
	}
	t.Cleanup(func() {
		input.Close()
		process.Wait()
	})
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		return nil, err
	}
	replies := json.NewDecoder(output)
	replies.DisallowUnknownFields()
	started := &runner{t, json.NewEncoder(input), replies}
	if _, err := started.call(runnerRequest{Op: "connect", Host: host, Port: number, Name: name, Password: password,
		CertificateAuthorityFile: certificateAuthorityFile}); err != nil {
		return nil, err
	}
	return pythonClient{pythonReads{runner: started}}, nil
}

func (c pythonClient) GetIfVersionDiffers(key []byte, version uint64) (client.Entry, bool, error) {
	return entryReply(c.call(runnerRequest{Op: "get_if_version_differs", Key: key, Version: version}))
}

func (c pythonClient) Sequence() (uint64, error) {
	reply, err := c.call(runnerRequest{Op: "sequence"})
	return reply.Sequence, err
}

func (c pythonClient) Put(key, value []byte) (uint64, error) {
	reply, err := c.call(runnerRequest{Op: "put", Key: key, Value: value})
	return reply.Version, err
}

func (c pythonClient) PutMany(pairs []client.Pair) ([]uint64, error) {
	request := runnerRequest{Op: "put_many"}
	for _, pair := range pairs {
		request.Pairs = append(request.Pairs, runnerPair(pair))
	}
	reply, err := c.call(request)
	return reply.Versions, err
}

func (c pythonClient) previous(request runnerRequest) (client.Previous, error) {
	reply, err := c.call(request)
	if err != nil {
		return client.Previous{}, err
	}
	return client.Previous{Version: reply.Version, Entry: reply.Entries[0].entry()}, nil
}

func (c pythonClient) PutReturningPrevious(key, value []byte) (client.Previous, error) {
	return c.previous(runnerRequest{Op: "put_returning_previous", Key: key, Value: value})
}

func (c pythonClient) Delete(key []byte) (uint64, error) {
	reply, err := c.call(runnerRequest{Op: "delete", Key: key})
	return reply.Sequence, err
}

func (c pythonClient) DeleteReturningPrevious(key []byte) (client.Previous, error) {
	return c.previous(runnerRequest{Op: "delete_returning_previous", Key: key})
}

func (c pythonClient) DeleteRange(start []byte, end *[]byte, limit *uint32) (uint64, error) {
	reply, err := c.call(runnerRequest{Op: "delete_range", Key: start, End: end, Limit: limit})
	return reply.Count, err
}

func (c pythonClient) Transaction(conditions []client.Condition, effects []client.Effect) (client.Result, bool, error) {
	request := runnerRequest{Op: "transaction"}
	for _, required := range conditions {
		var sent runnerCondition
		switch required := required.(type) {
		case client.AtVersion:
			sent = runnerCondition{Kind: "version", Key: required.Key, Version: required.Version}
		case client.Absent:
			sent = runnerCondition{Kind: "absent", Key: required.Key}
		case client.AtValue:
			sent = runnerCondition{Kind: "value", Key: required.Key, Value: required.Value}
		case client.RangeCondition:
			sent = runnerCondition{Kind: "range", Key: required.Start, End: required.End, Sequence: required.Sequence}
		}
		request.Conditions = append(request.Conditions, sent)
	}
	for _, change := range effects {
		var sent runnerEffect
		switch change := change.(type) {
		case client.Put:
			sent = runnerEffect{Kind: "put", Key: change.Key, Value: change.Value}
		case client.Delete:
			sent = runnerEffect{Kind: "delete", Key: change.Key}
		case client.Add:
			sent = runnerEffect{Kind: "add", Key: change.Key, Amount: change.Amount}
		}
		request.Effects = append(request.Effects, sent)
	}
	reply, err := c.call(request)
	return client.Result{Sequence: reply.Sequence, Sums: reply.Sums}, reply.Found, err
}

func (c pythonClient) Lease(key, owner []byte, milliseconds uint64) (client.Lease, error) {
	reply, err := c.call(runnerRequest{Op: "lease", Key: key, Value: owner, Milliseconds: milliseconds})
	return client.Lease{Taken: reply.Found, Expiry: reply.Expiry}, err
}

func (c pythonClient) SetCredential(name, password string) error {
	_, err := c.call(runnerRequest{Op: "set_credential", Name: name, Password: password})
	return err
}

func (c pythonClient) DeleteCredential(name string) (bool, error) {
	reply, err := c.call(runnerRequest{Op: "delete_credential", Name: name})
	return reply.Found, err
}

func (c pythonClient) ListCredentials() ([]string, error) {
	reply, err := c.call(runnerRequest{Op: "list_credentials"})
	return reply.Names, err
}

func (c pythonClient) SetCompressionDictionary(number uint32, dictionary []byte) error {
	_, err := c.call(runnerRequest{Op: "set_compression_dictionary", DictionaryNumber: number, Value: dictionary})
	return err
}

func (c pythonClient) DeleteProjectKeys(name string) (uint64, error) {
	reply, err := c.call(runnerRequest{Op: "delete_project_keys", Name: name})
	return reply.Count, err
}

func (c pythonClient) readSet(t *testing.T) readSetUnderTest {
	t.Helper()
	if _, err := c.call(runnerRequest{Op: "begin_read_set"}); err != nil {
		t.Fatal(err)
	}
	return pythonReadSet{pythonReads{c.runner, true}}
}

func (c pythonClient) run(_ *testing.T, attempts int, function func(readSetUnderTest) error) error {
	c.runner.send(runnerRequest{Op: "run", Attempts: attempts})
	var failure error
	for {
		reply := c.runner.receive()
		if !reply.Attempt {
			if reply.Error == "abort" {
				return failure
			}
			return reply.failure()
		}
		failure = function(pythonReadSet{pythonReads{c.runner, true}})
		ending := runnerRequest{Op: "return"}
		if failure != nil {
			ending = runnerRequest{Op: "abort", Message: failure.Error()}
			if errors.Is(failure, client.ErrReadSetChanged) {
				ending.Cause = "read_set_changed"
			}
		}
		c.runner.send(ending)
	}
}

type pythonReadSet struct{ pythonReads }

// write sends one of the read set's writes, which the Python client holds back.
func (r pythonReadSet) write(request runnerRequest) {
	if _, err := r.call(request); err != nil {
		r.runner.t.Error(err)
	}
}

func (r pythonReadSet) Put(key, value []byte) {
	r.write(runnerRequest{Op: "put", Key: key, Value: value})
}

func (r pythonReadSet) Delete(key []byte) { r.write(runnerRequest{Op: "delete", Key: key}) }

func (r pythonReadSet) Add(key []byte, amount int64) {
	r.write(runnerRequest{Op: "add", Key: key, Amount: amount})
}

func (r pythonReadSet) Commit(checkReads bool) error {
	_, err := r.call(runnerRequest{Op: "commit", CheckReads: checkReads})
	return err
}

func (r pythonReadSet) Result() (client.Result, bool) {
	reply, err := r.call(runnerRequest{Op: "result"})
	if err != nil {
		r.runner.t.Error(err)
	}
	return client.Result{Sequence: reply.Sequence, Sums: reply.Sums}, reply.Found
}

func (r pythonReadSet) ReadSequence() (uint64, bool) {
	reply, err := r.call(runnerRequest{Op: "read_sequence"})
	if err != nil {
		r.runner.t.Error(err)
	}
	return reply.Sequence, reply.Found
}
