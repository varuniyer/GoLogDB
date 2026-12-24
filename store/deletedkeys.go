package store

// deletedKeysCap is the number of deletions that the deleted-key table remembers. A test lowers it.
var deletedKeysCap = 100_000

// A deletion is a delete of a key at a sequence number.
type deletion struct {
	key      string
	sequence uint64
}

// The deleted-key table holds each deleted key with the sequence number of its last delete, for the newest
// deletedKeysCap deletes. It answers every question about a change after a sequence number at or above minimum,
// the minimum accepted sequence. The table keeps its entries in memory and starts empty at each open.
type deletedKeys struct {
	keys    *index
	queue   []deletion
	head    int
	minimum uint64
}

func newDeletedKeys() *deletedKeys { return &deletedKeys{keys: newIndex()} }

// record adds the deletes among the changes of a commit that ends at a sequence number. Each takes the
// commit's last sequence number, which a replay of the log gives it too, and a key that the commit deletes
// again takes no second queue entry, so each key's entries have distinct sequence numbers.
func (deleted *deletedKeys) record(changes []change, sequence uint64) {
	for _, currentChange := range changes {
		if !currentChange.isDelete {
			continue
		}
		if node, found := deleted.keys.find(currentChange.key); !found || node.version != sequence {
			deleted.keys.set(currentChange.key, item{version: sequence})
			deleted.queue = append(deleted.queue, deletion{currentChange.key, sequence})
		}
	}
	for len(deleted.queue)-deleted.head > deletedKeysCap {
		oldest := deleted.queue[deleted.head]
		deleted.queue[deleted.head] = deletion{}
		deleted.head++
		if node, found := deleted.keys.find(oldest.key); found && node.version == oldest.sequence {
			deleted.keys.remove(oldest.key)
		}
		deleted.minimum = max(deleted.minimum, oldest.sequence)
	}
	if deleted.head > 1024 && deleted.head > len(deleted.queue)/2 {
		deleted.queue, deleted.head = append([]deletion(nil), deleted.queue[deleted.head:]...), 0
	}
}
