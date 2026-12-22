package main

import (
	"encoding/binary"
	"math"
	"time"

	"gologdb/store"
)

// stream answers a follower's request for the log after its position. A request at the log's end waits up to
// the limit's streamWait for the next commit, so a follower that has caught up holds one open request.
func (s *server) stream(r *request, followed *followerConnection) []byte {
	var state byte
	acknowledgments := s.acknowledgments.Load()
	if r.operation == operationStreamSynchronous && acknowledgments != nil {
		committed, err := s.committed()
		if err != nil {
			return refusal(err)
		}
		state = acknowledgments.Report(store.FollowerIdentity(r.identity), followed.connection, r.storedSequence, committed)
		followed.identity, followed.reporting = store.FollowerIdentity(r.identity), true
	}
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
	if followed.reporting {
		acknowledgments.RecordAlive(followed.identity, followed.connection)
	}
	reply := binary.BigEndian.AppendUint32([]byte{statusOK, read.State}, read.Segment)
	reply = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(reply, uint64(read.Size)), read.Sequence)
	reply = appendBytes(reply, read.Data)
	if r.operation == operationStreamSynchronous {
		var required, counted int
		if acknowledgments != nil {
			required, counted = acknowledgments.Required(), acknowledgments.CountUpToDate()
		}
		reply = binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(append(reply, state), uint32(required)), uint32(counted))
	}
	return reply
}

// A followerConnection is the connection that a follower's requests arrive on. connection is its own, and identity is
// the follower that its requests name once reporting is set.
type followerConnection struct {
	connection uint64
	identity   store.FollowerIdentity
	reporting  bool
}

func (c *followerConnection) leave(s *server) {
	if c.reporting {
		s.acknowledgments.Load().RemoveFollower(c.identity, c.connection)
	}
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
