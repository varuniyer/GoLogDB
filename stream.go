package main

import (
	"encoding/binary"
	"math"
	"time"

	"gologdb/store"
)

// stream answers a follower's request for the log after its position. A request at the log's end waits up to
// the limit's streamWait for the next commit, so a follower that has caught up holds one open request.
func (s *server) stream(r *request) []byte {
	changed := s.store.Changed()
	read, err := s.readLog(r)
	if err == nil && read.State == store.LogData && len(read.Data) == 0 {
		select {
		case <-changed:
		case <-time.After(s.limits.streamWait):
		}
		read, err = s.readLog(r)
	}
	if err != nil {
		return refusal(err)
	}
	reply := binary.BigEndian.AppendUint32([]byte{statusOK, read.State}, read.Segment)
	reply = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(reply, uint64(read.Size)), read.Sequence)
	reply = appendBytes(reply, read.Data)
	if r.operation == opStreamSynchronous {
		reply = append(reply, make([]byte, 1+4+4)...)
	}
	return reply
}

// readLog reads the log for a stream request while it holds one of the slots for chunks in memory.
func (s *server) readLog(r *request) (store.LogRead, error) {
	s.streamReads <- struct{}{}
	defer func() { <-s.streamReads }()
	offset := int64(r.offset)
	if r.offset > math.MaxInt64 {
		offset = -1
	}
	return s.store.ReadLog(r.segment, offset, r.value, s.limits.streamChunkBytes)
}
