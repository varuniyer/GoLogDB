package store

import (
	"math/rand/v2"
	"strings"
)

const levels = 20

// putBytes returns the bytes that encodeRecord writes for a put of a key and a value of a length.
func putBytes(key string, length uint32) int64 { return int64(len(key)) + int64(length) + 21 }

// A node is one key of the index. Its value is length bytes at offset in the log. previous is the
// node before it in key order, which is the head for the first key.
type node struct {
	key          string
	offset       int64
	length       uint32
	isCompressed bool
	version      uint64
	next         []*node
	previous     *node
}

// An index is a skip list of the store's keys in order. liveBytes is the size of the puts that a
// log of the index's keys alone holds, and count is the number of keys.
type index struct {
	head      *node
	liveBytes int64
	count     int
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

// prefixEnd returns the key that ends the keys with a prefix, which is the prefix without its trailing
// bytes of 0xff and with its last remaining byte raised by one. A prefix of 0xff bytes alone is unbounded above, so it returns false.
func prefixEnd(prefix string) (end string, bounded bool) {
	if bound := strings.TrimRight(prefix, "\xff"); bound != "" {
		return bound[:len(bound)-1] + string([]byte{bound[len(bound)-1] + 1}), true
	}
	return "", false
}

// atOrAfter returns the first node whose key is key or sorts after it.
func (x *index) atOrAfter(key string) *node { return x.before(key)[0].next[0] }

func (x *index) find(key string) (*node, bool) {
	found := x.atOrAfter(key)
	return found, found != nil && found.key == key
}

func (x *index) set(key string, offset int64, length uint32, version uint64, isCompressed bool) {
	update := x.before(key)
	if found := update[0].next[0]; found != nil && found.key == key {
		x.liveBytes += putBytes(key, length) - putBytes(key, found.length)
		found.offset, found.length, found.isCompressed, found.version = offset, length, isCompressed, version
		return
	}
	added := x.newNode(key, offset, length, version, isCompressed, update[0])
	for level := range added.next {
		added.next[level] = update[level].next[level]
		update[level].next[level] = added
	}
	if added.next[0] != nil {
		added.next[0].previous = added
	}
}

// newNode returns a node of a random height for a key that sorts after previous, and counts the node in the index.
func (x *index) newNode(key string, offset int64, length uint32, version uint64, isCompressed bool, previous *node) *node {
	height := 1
	for height < levels && rand.Uint32()&3 == 0 {
		height++
	}
	x.liveBytes += putBytes(key, length)
	x.count++
	return &node{key: key, offset: offset, length: length, isCompressed: isCompressed, version: version, next: make([]*node, height), previous: previous}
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
	if found.next[0] != nil {
		found.next[0].previous = update[0]
	}
	x.liveBytes -= putBytes(key, found.length)
	x.count--
}

// A builder appends keys that arrive in increasing order to an empty index, which links each node after the
// last one without a search.
type builder struct {
	keys  *index
	tails [levels]*node
	last  *node
}

func newBuilder(keys *index) *builder {
	b := &builder{keys: keys, last: keys.head}
	for level := range b.tails {
		b.tails[level] = keys.head
	}
	return b
}

// add appends a key and reports false for a key that sorts at or before the last one.
func (b *builder) add(key string, offset int64, length uint32, version uint64, isCompressed bool) bool {
	if b.last != b.keys.head && key <= b.last.key {
		return false
	}
	added := b.keys.newNode(key, offset, length, version, isCompressed, b.last)
	for level := range added.next {
		b.tails[level].next[level] = added
		b.tails[level] = added
	}
	b.last = added
	return true
}
