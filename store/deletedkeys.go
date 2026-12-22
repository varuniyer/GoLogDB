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
// the minimum accepted sequence. The table lives in memory and starts empty at each open.
type deletedKeys struct {
	keys    index
	queue   []deletion
	head    int
	minimum uint64
}

func newDeletedKeys() *deletedKeys { return &deletedKeys{keys: newIndex()} }

// record adds the deletes among the changes of a commit that ends at a sequence number. Each takes the
// commit's last sequence number, which a replay of the log gives it too, and a key that the commit deletes
// again takes no second queue entry, so each key's entries have distinct sequence numbers.
func (d *deletedKeys) record(changes []change, sequence uint64) {
	for _, c := range changes {
		if !c.isDelete {
			continue
		}
		if node, found := d.keys.find(c.key); !found || node.version != sequence {
			d.keys.set(c.key, 0, 0, sequence, false)
			d.queue = append(d.queue, deletion{c.key, sequence})
		}
	}
	for len(d.queue)-d.head > deletedKeysCap {
		oldest := d.queue[d.head]
		d.queue[d.head] = deletion{}
		d.head++
		if node, found := d.keys.find(oldest.key); found && node.version == oldest.sequence {
			d.keys.remove(oldest.key)
		}
		d.minimum = max(d.minimum, oldest.sequence)
	}
	if d.head > 1024 && d.head > len(d.queue)/2 {
		d.queue, d.head = append([]deletion(nil), d.queue[d.head:]...), 0
	}
}
