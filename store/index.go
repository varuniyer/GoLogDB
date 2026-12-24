package store

import (
	"iter"
	"math/rand/v2"
	"sync"
)

// nodeBytes is about the memory that a node takes besides its key and value.
const nodeBytes = 128

// An indexNode is one key of an index, in a treap. owner is that of the index that may change the node in place.
type indexNode struct {
	key string
	item
	left, right *indexNode
	priority    uint32
	owner       *byte
}

// An index is an ordered map in memory, a treap whose clones share nodes. A change to a clone copies the nodes on its path,
// so reads of the index it was cloned from may run beside changes to a clone. bytes is about the nodes' memory, count is the number of keys,
// and inBelow records, for a key of a layer of changes, whether what lies under the layer holds the key.
type index struct {
	root    *indexNode
	bytes   int
	count   int
	owner   *byte
	inBelow *sync.Map
}

func newIndex() *index { return &index{owner: new(byte), inBelow: &sync.Map{}} }

// clone returns an index with the same keys, which changes apart from this one.
func (keys *index) clone() *index {
	copied := *keys
	copied.owner = new(byte)
	return &copied
}

// own returns a node that the index may change.
func (keys *index) own(node *indexNode) *indexNode {
	if node.owner == keys.owner {
		return node
	}
	copied := *node
	copied.owner = keys.owner
	return &copied
}

func (keys *index) find(key string) (*indexNode, bool) {
	for node := keys.root; node != nil; {
		switch {
		case key < node.key:
			node = node.left
		case key > node.key:
			node = node.right
		default:
			return node, true
		}
	}
	return nil, false
}

func (keys *index) set(key string, held item) { keys.root = keys.insertBelow(keys.root, key, held) }

func (keys *index) insertBelow(node *indexNode, key string, held item) *indexNode {
	if node == nil {
		keys.bytes += len(key) + len(held.logged) + nodeBytes
		keys.count++
		return &indexNode{key: key, item: held, priority: rand.Uint32(), owner: keys.owner}
	}
	node = keys.own(node)
	switch {
	case key < node.key:
		if node.left = keys.insertBelow(node.left, key, held); node.left.priority > node.priority {
			rotated := node.left
			node.left, rotated.right = rotated.right, node
			return rotated
		}
	case key > node.key:
		if node.right = keys.insertBelow(node.right, key, held); node.right.priority > node.priority {
			rotated := node.right
			node.right, rotated.left = rotated.left, node
			return rotated
		}
	default:
		keys.bytes += len(held.logged) - len(node.logged)
		node.item = held
	}
	return node
}

// subtreeWithout returns the subtree at node, which holds key, without it.
func (keys *index) subtreeWithout(node *indexNode, key string) *indexNode {
	if node.key == key {
		keys.bytes -= len(key) + len(node.logged) + nodeBytes
		keys.count--
		return keys.join(node.left, node.right)
	}
	node = keys.own(node)
	if key < node.key {
		node.left = keys.subtreeWithout(node.left, key)
	} else {
		node.right = keys.subtreeWithout(node.right, key)
	}
	return node
}

// join returns one treap of two, where every key of left sorts before every key of right.
func (keys *index) join(left, right *indexNode) *indexNode {
	switch {
	case left == nil:
		return right
	case right == nil:
		return left
	case left.priority > right.priority:
		left = keys.own(left)
		left.right = keys.join(left.right, right)
		return left
	}
	right = keys.own(right)
	right.left = keys.join(left, right.left)
	return right
}

// A cursor steps through the keys of an index in key order or in reverse. path holds the nodes that are
// still to come, the next one last.
type cursor struct {
	path    []*indexNode
	reverse bool
}

// openCursor starts at the first key from low on, or with reverse at the last key, which lies before high when
// bounded is set.
func (keys *index) openCursor(low, high string, bounded, reverse bool) *cursor {
	keyCursor := &cursor{reverse: reverse}
	for node := keys.root; node != nil; {
		switch {
		case !reverse && node.key >= low:
			keyCursor.path, node = append(keyCursor.path, node), node.left
		case !reverse:
			node = node.right
		case !bounded || node.key < high:
			keyCursor.path, node = append(keyCursor.path, node), node.right
		default:
			node = node.left
		}
	}
	return keyCursor
}

func (keyCursor *cursor) peek() *indexNode {
	if len(keyCursor.path) == 0 {
		return nil
	}
	return keyCursor.path[len(keyCursor.path)-1]
}

func (keyCursor *cursor) advance() {
	node := keyCursor.peek()
	keyCursor.path = keyCursor.path[:len(keyCursor.path)-1]
	if keyCursor.reverse {
		for node = node.left; node != nil; node = node.right {
			keyCursor.path = append(keyCursor.path, node)
		}
		return
	}
	for node = node.right; node != nil; node = node.left {
		keyCursor.path = append(keyCursor.path, node)
	}
}

// within yields the nodes of the keys from low up to high, which bounds them only when bounded is set.
func (keys *index) within(low, high string, bounded bool) iter.Seq[*indexNode] {
	return func(yield func(*indexNode) bool) {
		for keyCursor := keys.openCursor(low, high, bounded, false); ; keyCursor.advance() {
			node := keyCursor.peek()
			if node == nil || bounded && node.key >= high || !yield(node) {
				return
			}
		}
	}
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
