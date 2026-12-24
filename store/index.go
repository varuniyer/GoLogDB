package store

import (
	"iter"
	"math/rand/v2"
)

const skipListLevels = 20

// An item is what the store holds under a key. Its stored value is length bytes at offset in the log.
type item struct {
	offset       int64
	length       uint32
	isCompressed bool
	version      uint64
}

// A node is one key of the index. previous is the node before it in key order, which is the head for the first key.
type node struct {
	key string
	item
	next     []*node
	previous *node
}

// An index is a skip list of the store's keys in order, and count is the number of keys.
type index struct {
	head  *node
	count int
}

func newIndex() *index { return &index{head: &node{next: make([]*node, skipListLevels)}} }

// nodesBefore returns, for each level, the last node whose key sorts before key.
func (index *index) nodesBefore(key string) [skipListLevels]*node {
	var previousNodes [skipListLevels]*node
	currentNode := index.head
	for level := skipListLevels - 1; level >= 0; level-- {
		for currentNode.next[level] != nil && currentNode.next[level].key < key {
			currentNode = currentNode.next[level]
		}
		previousNodes[level] = currentNode
	}
	return previousNodes
}

// prefixEnd returns the key that ends the keys with a prefix, which is the prefix without its trailing
// bytes of 0xff and with its last remaining byte raised by one. A prefix of 0xff bytes alone is unbounded above, so it returns false.
func prefixEnd(prefix string) (end string, bounded bool) {
	bound := prefix
	// The loop compares bytes, because strings.TrimRight reads any byte that is not valid UTF-8 as the cutset's.
	for bound != "" && bound[len(bound)-1] == 0xff {
		bound = bound[:len(bound)-1]
	}
	if bound != "" {
		return bound[:len(bound)-1] + string([]byte{bound[len(bound)-1] + 1}), true
	}
	return "", false
}

// within yields the nodes of the keys from low up to high, which bounds them only when bounded is set.
func (index *index) within(low, high string, bounded bool) iter.Seq[*node] {
	return func(yield func(*node) bool) {
		for currentNode := index.atOrAfter(low); currentNode != nil && (!bounded || currentNode.key < high) && yield(currentNode); currentNode = currentNode.next[0] {
		}
	}
}

// atOrAfter returns the first node whose key is key or sorts after it.
func (index *index) atOrAfter(key string) *node { return index.nodesBefore(key)[0].next[0] }

func (index *index) find(key string) (*node, bool) {
	found := index.atOrAfter(key)
	return found, found != nil && found.key == key
}

func (index *index) set(key string, held item) {
	previousNodes := index.nodesBefore(key)
	if found := previousNodes[0].next[0]; found != nil && found.key == key {
		found.item = held
		return
	}
	added := index.newNode(key, held, previousNodes[0])
	for level := range added.next {
		added.next[level] = previousNodes[level].next[level]
		previousNodes[level].next[level] = added
	}
	if added.next[0] != nil {
		added.next[0].previous = added
	}
}

// newNode returns a node of a random height for a key that sorts after previous, and counts the node in the index.
func (index *index) newNode(key string, held item, previous *node) *node {
	height := 1
	for height < skipListLevels && rand.Uint32()&3 == 0 {
		height++
	}
	index.count++
	return &node{key: key, item: held, next: make([]*node, height), previous: previous}
}

func (index *index) remove(key string) {
	previousNodes := index.nodesBefore(key)
	found := previousNodes[0].next[0]
	if found == nil || found.key != key {
		return
	}
	for level := range found.next {
		previousNodes[level].next[level] = found.next[level]
	}
	if found.next[0] != nil {
		found.next[0].previous = previousNodes[0]
	}
	index.count--
}
