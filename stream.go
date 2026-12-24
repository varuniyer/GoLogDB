package main

import (
	"encoding/binary"
	"math"
	"time"

	"GoLogDB/store"
)

// checkpointSegment is the segment that a request names to read the image of a checkpoint.
const checkpointSegment = math.MaxUint32

// stream answers a replica's request for the log after its position, or for a part of a checkpoint. A request at the log's end waits up to
// the limit's streamWait for the next commit, so a replica that has caught up holds one open request.
func (server *server) stream(incomingRequest *request, connectedReplica *replicaConnection) []byte {
	var state byte
	acknowledgments := server.acknowledgments.Load()
	if incomingRequest.operation == operationStreamSynchronous && acknowledgments != nil {
		committed, err := server.committed()
		if err != nil {
			return refusal(err)
		}
		state = acknowledgments.Report(store.ReplicaIdentity(incomingRequest.identity), connectedReplica.connection, incomingRequest.storedSequence, committed)
		connectedReplica.identity, connectedReplica.reporting = store.ReplicaIdentity(incomingRequest.identity), true
	}
	if connectedReplica.retention == nil {
		connectedReplica.retention = server.store.Retain()
	}
	changed := server.store.Changed()
	read, err := server.readLog(incomingRequest, connectedReplica.retention)
	if err == nil && read.State == store.LogData && read.AtEnd(incomingRequest.segment) {
		select {
		case <-changed:
		case <-time.After(server.limits.streamWait):
		}
		read, err = server.readLog(incomingRequest, connectedReplica.retention)
	}
	if err != nil {
		return refusal(err)
	}
	if connectedReplica.reporting {
		acknowledgments.RecordAlive(connectedReplica.identity, connectedReplica.connection)
	}
	reply := binary.BigEndian.AppendUint32([]byte{statusOK, read.State}, read.Segment)
	reply = binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(reply, uint64(read.Size)), read.Sequence)
	reply = appendBytes(reply, read.Data)
	if incomingRequest.operation == operationStreamSynchronous {
		var required, counted int
		if acknowledgments != nil {
			required, counted = acknowledgments.Required(), acknowledgments.CountUpToDate()
		}
		reply = binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(append(reply, state), uint32(required)), uint32(counted))
	}
	return reply
}

// A replicaConnection is the connection that a replica's requests arrive on. connection is its own, and identity is
// the replica that its requests name once reporting is set. retention keeps what the replica reads of the store.
type replicaConnection struct {
	connection uint64
	identity   store.ReplicaIdentity
	reporting  bool
	retention  *store.Retention
}

func (connectedReplica *replicaConnection) leave(server *server) {
	if connectedReplica.retention != nil {
		connectedReplica.retention.Release()
	}
	if connectedReplica.reporting {
		server.acknowledgments.Load().RemoveReplica(connectedReplica.identity, connectedReplica.connection)
	}
}

// readLog reads the log or a checkpoint for a stream request while it holds one of the slots for chunks in memory.
func (server *server) readLog(incomingRequest *request, retention *store.Retention) (store.LogRead, error) {
	server.streamReads <- struct{}{}
	defer func() { <-server.streamReads }()
	offset := int64(incomingRequest.offset)
	if incomingRequest.offset > math.MaxInt64 {
		offset = -1
	}
	if incomingRequest.segment == checkpointSegment {
		return retention.ReadCheckpoint(offset, server.limits.streamChunkBytes)
	}
	retention.KeepSegments(incomingRequest.segment)
	return server.store.ReadLog(incomingRequest.segment, offset, incomingRequest.value, server.limits.streamChunkBytes)
}
