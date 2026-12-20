package store

import "math/rand/v2"

const levels = 20

// putBytes returns the bytes that encodeRecord writes for a put of a key and a value of a length.
func putBytes(key string, length uint32) int64 { return int64(len(key)) + int64(length) + 21 }

// A node is one key of the index. Its value is length bytes at offset in the log.
type node struct {
	key     string
	offset  int64
	length  uint32
	version uint64
	next    []*node
}

// An index is a skip list of the store's keys in order. liveBytes is the size of the puts that a
// log of the index's keys alone holds.
type index struct {
	head      *node
	liveBytes int64
}

func newIndex() index { return index{head: &node{next: make([]*node, levels)}} }

// before returns, for each level, the last node whose key sorts before key.
func (x *index) before(key string) [levels]*node {
	var update [levels]*node
	at := x.head
	for level := levels - 1; level >= 0; level-- {
		for at.next[level] != nil && at.next[level].key < key {
			at = at.next[level]
		}
		update[level] = at
	}
	return update
}

func (x *index) find(key string) (*node, bool) {
	found := x.before(key)[0].next[0]
	return found, found != nil && found.key == key
}

func (x *index) set(key string, offset int64, length uint32, version uint64) {
	update := x.before(key)
	if found := update[0].next[0]; found != nil && found.key == key {
		x.liveBytes += putBytes(key, length) - putBytes(key, found.length)
		found.offset, found.length, found.version = offset, length, version
		return
	}
	height := 1
	for height < levels && rand.Uint32()&3 == 0 {
		height++
	}
	added := &node{key: key, offset: offset, length: length, version: version, next: make([]*node, height)}
	for level := range height {
		added.next[level] = update[level].next[level]
		update[level].next[level] = added
	}
	x.liveBytes += putBytes(key, length)
}

func (x *index) remove(key string) {
	update := x.before(key)
	found := update[0].next[0]
	if found == nil || found.key != key {
		return
	}
	for level := range found.next {
		update[level].next[level] = found.next[level]
	}
	x.liveBytes -= putBytes(key, found.length)
}
