package client

import (
	"bytes"
	"errors"
	"fmt"
	"iter"

	"GoLogDB/caps"
)

// ErrReadSetChanged is a read set's refusal: a recorded read changed, or the sequence number of one is below the
// server's minimum accepted sequence.
var ErrReadSetChanged = errors.New("A key or range that the read set read changed, or the server cannot tell.")

type keyRead struct {
	key     []byte
	version uint64
	found   bool
}

// A ReadSetTransaction records its reads and holds back its writes. Its commit applies the writes when every key that it
// read is unchanged and every scanned or counted range is free of puts and deletes since the read. A scan or a
// count reads the server's committed state and leaves out the writes that the read set holds.
type ReadSetTransaction struct {
	client    *Client
	keys      []keyRead
	positions map[string]int
	scans     []*scanRecord
	effects   []Effect
	written   map[string]Effect
	committed bool
	result    *Result
}

// NewReadSetTransaction returns an empty read set over this connection.
func (c *Client) NewReadSetTransaction() *ReadSetTransaction {
	return &ReadSetTransaction{client: c, positions: map[string]int{}, written: map[string]Effect{}}
}

// RunReadSetTransaction calls function with a new read set and commits it, and repeats both while they fail with
// ErrReadSetChanged, for at most attempts calls. Any other failure ends the loop at once.
func (c *Client) RunReadSetTransaction(attempts int, function func(*ReadSetTransaction) error) error {
	if attempts < 1 {
		return errors.New("attempts is at least 1.")
	}
	for attempt := 1; ; attempt++ {
		readSet := c.NewReadSetTransaction()
		err := function(readSet)
		if err == nil && !readSet.committed {
			err = readSet.Commit(false)
		}
		if attempt == attempts || !errors.Is(err, ErrReadSetChanged) {
			return err
		}
	}
}

func (r *ReadSetTransaction) record(key []byte, version uint64, found bool) error {
	position, seen := r.positions[string(key)]
	if !seen {
		r.positions[string(key)] = len(r.keys)
		r.keys = append(r.keys, keyRead{bytes.Clone(key), version, found})
		return nil
	}
	if r.keys[position].version != version || r.keys[position].found != found {
		return fmt.Errorf("The key %q changed between two reads of the read set. %w", key, ErrReadSetChanged)
	}
	return nil
}

// held returns whether the read set holds a write of the key, and the Entry that reading the key would give,
// which has version 0 because the write gets its version at the commit.
func (r *ReadSetTransaction) held(key []byte) (written bool, entry *Entry, err error) {
	switch effect := r.written[string(key)].(type) {
	case Add:
		return true, nil, fmt.Errorf("The key %q holds an add whose sum the server computes at the commit.", key)
	case Put:
		return true, &Entry{key, effect.Value, 0, true}, nil
	case Delete:
		return true, nil, nil
	}
	return false, nil, nil
}

// Get is Client.Get, and records the key's version or its absence.
func (r *ReadSetTransaction) Get(key []byte) (Entry, bool, error) {
	written, held, err := r.held(key)
	if written {
		if held == nil {
			return Entry{}, false, err
		}
		return *held, true, nil
	}
	entry, found, err := r.client.Get(key)
	if err == nil {
		err = r.record(key, entry.Version, found)
	}
	return entry, found && err == nil, err
}

// Version is Client.Version, and records the key's version or its absence.
func (r *ReadSetTransaction) Version(key []byte) (uint64, bool, error) {
	written, held, err := r.held(key)
	if written {
		return 0, held != nil, err
	}
	version, found, err := r.client.Version(key)
	if err == nil {
		err = r.record(key, version, found)
	}
	return version, found && err == nil, err
}

// MultiGet is Client.MultiGet, and records each key.
func (r *ReadSetTransaction) MultiGet(keys [][]byte) ([]*Entry, error) {
	entries := make([]*Entry, len(keys))
	var unwritten [][]byte
	var positions []int
	for i, key := range keys {
		written, held, err := r.held(key)
		if err != nil {
			return nil, err
		}
		if written {
			entries[i] = held
		} else {
			unwritten, positions = append(unwritten, key), append(positions, i)
		}
	}
	fetched, err := r.client.MultiGet(unwritten)
	if err != nil {
		return nil, err
	}
	for i, entry := range fetched {
		var version uint64
		if entry != nil {
			version = entry.Version
		}
		if err := r.record(unwritten[i], version, entry != nil); err != nil {
			return nil, err
		}
		entries[positions[i]] = entry
	}
	return entries, nil
}

// ReadSequence returns the lowest sequence number that a scan or a count of the read set read at, and false
// before the first.
func (r *ReadSetTransaction) ReadSequence() (uint64, bool) {
	var lowest uint64
	found := false
	for _, scan := range r.scans {
		if scan.sequenced && (!found || scan.sequence < lowest) {
			lowest, found = scan.sequence, true
		}
	}
	return lowest, found
}

// ScanRange is Client.ScanRange. The range that the read set records ends at the last key that the caller took,
// unless the caller took the scan to its end.
func (r *ReadSetTransaction) ScanRange(start []byte, end *[]byte, options ScanOptions) iter.Seq2[Entry, error] {
	start = bytes.Clone(start)
	if end != nil {
		end = new(bytes.Clone(*end))
	}
	return func(yield func(Entry, error) bool) {
		// Each pass over the iterator is a read of its own.
		record := &scanRecord{start: start, end: end, reverse: options.Reverse}
		r.scans = append(r.scans, record)
		r.client.entries(request(operationRangeScan, start, endKey(end)), options, record)(yield)
	}
}

// Scan is Client.Scan through a range scan, which records the prefix's range as ScanRange does.
func (r *ReadSetTransaction) Scan(prefix []byte, options ScanOptions) iter.Seq2[Entry, error] {
	return r.ScanRange(prefix, PrefixEnd(prefix), options)
}

// counted sends the Sequence request and the Count request together, and records the prefix's range at that
// sequence number.
func (r *ReadSetTransaction) counted(prefix []byte, grouping byte, parameter uint32) (fields, error) {
	if err := r.client.send([]byte{operationSequence}, countBody(prefix, grouping, parameter)); err != nil {
		return fields{}, err
	}
	sequenceReply, sequenceFailure := r.client.receive()
	countReply, countFailure := r.client.receive()
	sequence := sequenceReply.uint64()
	if err := errors.Join(sequenceFailure, countFailure, sequenceReply.err); err != nil {
		return fields{}, err
	}
	r.scans = append(r.scans, &scanRecord{start: bytes.Clone(prefix), end: PrefixEnd(prefix),
		sequence: sequence, sequenced: true, finished: true})
	return countReply, nil
}

// Count is Client.Count, and records the prefix's range.
func (r *ReadSetTransaction) Count(prefix []byte) (uint64, error) {
	reply, err := r.counted(prefix, groupingNone, 0)
	if err != nil {
		return 0, err
	}
	number := reply.uint64()
	return number, reply.err
}

func (r *ReadSetTransaction) grouped(prefix []byte, grouping byte, parameter uint32) ([]Group, error) {
	reply, err := r.counted(prefix, grouping, parameter)
	if err != nil {
		return nil, err
	}
	return reply.groups()
}

// CountByDelimiter is Client.CountByDelimiter, and records the prefix's range.
func (r *ReadSetTransaction) CountByDelimiter(prefix []byte, delimiter byte) ([]Group, error) {
	return r.grouped(prefix, groupingByDelimiter, uint32(delimiter))
}

// CountByLength is Client.CountByLength, and records the prefix's range.
func (r *ReadSetTransaction) CountByLength(prefix []byte, length uint32) ([]Group, error) {
	return r.grouped(prefix, groupingByLength, length)
}

func (r *ReadSetTransaction) write(effect Effect) {
	r.effects = append(r.effects, effect)
	r.written[string(effect.key())] = effect
}

// Put holds back the put, like Delete and Add, until the commit, which applies the writes in the order of the calls.
func (r *ReadSetTransaction) Put(key, value []byte) {
	r.write(Put{bytes.Clone(key), bytes.Clone(value)})
}

func (r *ReadSetTransaction) Delete(key []byte) { r.write(Delete{bytes.Clone(key)}) }

func (r *ReadSetTransaction) Add(key []byte, amount int64) { r.write(Add{bytes.Clone(key), amount}) }

// Conditions returns the conditions that the reads so far make, and fails when they pass the server's caps.
func (r *ReadSetTransaction) Conditions() ([]Condition, error) {
	var conditions []Condition
	for _, read := range r.keys {
		if read.found {
			conditions = append(conditions, AtVersion{read.key, read.version})
		} else {
			conditions = append(conditions, Absent{read.key})
		}
	}
	type bounds struct {
		start, end string
	}
	var ranges []RangeCondition
	positions := map[bounds]int{}
	for _, scan := range r.scans {
		// A scan has seen its whole range once it read to the end, and otherwise the keys through the last one taken.
		if !scan.sequenced || (scan.last == nil && !scan.finished) {
			continue
		}
		start, end := scan.start, scan.end
		if !scan.finished {
			if scan.reverse {
				start = *scan.last
			} else {
				end = new(append(bytes.Clone(*scan.last), 0))
			}
		}
		seen := bounds{string(start), string(endKey(end))}
		if position, ok := positions[seen]; ok {
			ranges[position].Sequence = min(ranges[position].Sequence, scan.sequence)
			continue
		}
		positions[seen] = len(ranges)
		ranges = append(ranges, RangeCondition{start, end, scan.sequence})
	}
	if len(r.keys) > caps.KeyConditions {
		return nil, fmt.Errorf("The read set holds %d keys, and a transaction takes at most %d.", len(r.keys), caps.KeyConditions)
	}
	if len(ranges) > caps.RangeConditions {
		return nil, fmt.Errorf("The read set holds %d ranges, and a transaction takes at most %d.", len(ranges), caps.RangeConditions)
	}
	for _, condition := range ranges {
		conditions = append(conditions, condition)
	}
	return conditions, nil
}

// Commit sends the writes with the conditions of the reads, and returns ErrReadSetChanged when the server refuses
// them. Without writes, it sends only when checkReads is true and the read set holds a read.
func (r *ReadSetTransaction) Commit(checkReads bool) error {
	if r.committed {
		return errors.New("The read set committed already.")
	}
	conditions, err := r.Conditions()
	if err != nil {
		return err
	}
	r.committed = true
	if len(r.effects) == 0 && !(checkReads && len(conditions) > 0) {
		return nil
	}
	result, applied, err := r.client.Transaction(conditions, r.effects)
	if err != nil {
		return err
	}
	if !applied {
		return ErrReadSetChanged
	}
	r.result = &result
	return nil
}

// Result returns the reply of the commit's transaction, and false when the commit sent none that applied.
func (r *ReadSetTransaction) Result() (Result, bool) {
	if r.result == nil {
		return Result{}, false
	}
	return *r.result, true
}
