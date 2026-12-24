package store

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"
)

// pageBytes is the size of a page of the tree's file. It is a variable so that a test can lower it.
var pageBytes = 16 << 10

// A page is its checksum, the link to the page that continues it, the length of its data, and the data.
// Pages 0 and 1 hold the roots.
const pageHeaderBytes = 13

func pageDataBytes() int { return pageBytes - pageHeaderBytes }

// A pageLink is the number of a page, and Present is false where the page is absent: an empty tree, no meta
// data, or a chain's end.
type pageLink struct {
	Number  uint32
	Present bool
}

// An item is what the store holds under a key. A leaf's large value has a place instead of its bytes.
// An inner node's entry names its child in page and counts the child's keys in keys.
type item struct {
	version      uint64
	logged       []byte
	place        *valuePlace
	page         uint32
	length       uint32
	keys         uint64
	isCompressed bool
	isDeleted    bool
}

// A valuePlace is where a value file holds a value's record.
type valuePlace struct{ number, offset uint64 }

type entry struct {
	key string
	item
}

// A treeNode is a decoded node of the B+tree. An inner node's entry i holds the keys from its key up to
// the next entry's key, and entry 0 also holds every key below its own.
type treeNode struct {
	leaf    bool
	entries []entry
	chain   []uint32
	bytes   int
	used    atomic.Bool
}

// search returns the number of entries whose keys sort before key.
func (node *treeNode) search(key string) int {
	return sort.Search(len(node.entries), func(i int) bool { return node.entries[i].key >= key })
}

// childIndex returns the index of the entry of an inner node under which key belongs.
func (node *treeNode) childIndex(key string) int {
	return max(sort.Search(len(node.entries), func(i int) bool { return node.entries[i].key > key })-1, 0)
}

// A failure carries an error of the tree's files up to the guard of the call that reached the file.
type failure struct{ error }

// guard, when deferred, turns a failure into the function's error.
func guard(err *error) {
	switch recovered := recover().(type) {
	case nil:
	case failure:
		*err = recovered.error
	default:
		panic(recovered)
	}
}

func check(err error) {
	if err != nil {
		panic(failure{err})
	}
}

func newPager(files fileSystem, directory string, tree file, capacityBytes int) *pager {
	return &pager{file: tree, files: files, directory: directory, openValueFiles: map[uint64]file{}, cache: map[uint32]*treeNode{}, capacityBytes: capacityBytes}
}

// A pager reads and writes the pages of the tree's file, and keeps decoded nodes up to capacityBytes.
type pager struct {
	file                       file
	files                      fileSystem
	directory                  string
	openValueFiles             map[uint64]file
	mutex                      sync.Mutex
	cache                      map[uint32]*treeNode
	cachedBytes, capacityBytes int
}

func pageChecksum(number uint32, rest []byte) uint32 {
	return crc32.Update(crc32.Checksum(binary.BigEndian.AppendUint32(nil, number), castagnoli), castagnoli, rest)
}

func encodePage(number uint32, next pageLink, data []byte) []byte {
	page := make([]byte, pageBytes)
	binary.BigEndian.PutUint32(page[4:], next.Number)
	if next.Present {
		page[8] = 1
	}
	binary.BigEndian.PutUint32(page[9:], uint32(len(data)))
	copy(page[pageHeaderBytes:], data)
	binary.BigEndian.PutUint32(page, pageChecksum(number, page[4:pageHeaderBytes+len(data)]))
	return page
}

// A damagedPage is the number of a page whose checksum fails.
type damagedPage uint32

func (number damagedPage) Error() string {
	return fmt.Sprintf("the page %d of the tree is damaged", uint32(number))
}

func (pages *pager) readPage(number uint32) (next pageLink, data []byte, err error) {
	page := make([]byte, pageBytes)
	if _, err := pages.file.ReadAt(page, int64(number)*int64(pageBytes)); err != nil && err != io.EOF {
		return next, nil, err
	}
	length := int(binary.BigEndian.Uint32(page[9:]))
	if length > pageDataBytes() || pageChecksum(number, page[4:pageHeaderBytes+length]) != binary.BigEndian.Uint32(page) {
		return next, nil, damagedPage(number)
	}
	return pageLink{binary.BigEndian.Uint32(page[4:]), page[8] == 1}, page[pageHeaderBytes : pageHeaderBytes+length], nil
}

// readChain returns the data of the chain of pages that starts at first, and the chain's pages.
func (pages *pager) readChain(first uint32) (data []byte, chain []uint32) {
	for link := (pageLink{first, true}); link.Present; {
		next, part, err := pages.readPage(link.Number)
		check(err)
		data, chain, link = append(data, part...), append(chain, link.Number), next
	}
	return data, chain
}

// writeChain writes data to a chain of pages, which must have room for all of it.
func (pages *pager) writeChain(chain []uint32, data []byte) {
	for i, number := range chain {
		next, part := pageLink{}, data[:min(len(data), pageDataBytes())]
		if data = data[len(part):]; i+1 < len(chain) {
			next = pageLink{chain[i+1], true}
		}
		pages.mutex.Lock()
		if held, found := pages.cache[number]; found {
			pages.cachedBytes -= held.bytes
			delete(pages.cache, number)
		}
		pages.mutex.Unlock()
		_, err := pages.file.WriteAt(encodePage(number, next, part), int64(number)*int64(pageBytes))
		check(err)
	}
	if len(data) > 0 {
		check(fmt.Errorf("a chain of %d pages leaves %d bytes unwritten", len(chain), len(data)))
	}
}

// node returns the node that starts at a page. To drop nodes, the cache iterates over its map, and a node
// used since the last pass survives one more.
func (pages *pager) node(number uint32) *treeNode {
	pages.mutex.Lock()
	held, found := pages.cache[number]
	pages.mutex.Unlock()
	if found {
		held.used.Store(true)
		return held
	}
	data, chain := pages.readChain(number)
	node := &treeNode{leaf: data[0] == 1, chain: chain}
	fields := decoder{data: data, at: 1}
	var keys, key []byte
	var ends []int
	for fields.at < len(data) {
		key = append(key[:fields.uvarint()], fields.bytes(fields.uvarint())...)
		keys = append(keys, key...)
		ends = append(ends, len(keys))
		var held entry
		if !node.leaf {
			held.page, held.keys = uint32(fields.uvarint()), fields.uvarint()
		} else {
			held.isCompressed = fields.bytes(1)[0] == 1
			held.version = fields.uvarint()
			held.length = uint32(fields.uvarint())
			if !isInline(held.length) {
				held.place = &valuePlace{binary.BigEndian.Uint64(fields.bytes(8)), fields.uvarint()}
			} else {
				held.logged = fields.bytes(uint64(held.length))
			}
		}
		node.entries = append(node.entries, held)
	}
	all, start := string(keys), 0
	for i, end := range ends {
		node.entries[i].key, start = all[start:end], end
	}
	node.bytes = len(data) + len(all) + int(unsafe.Sizeof(entry{}))*len(ends)
	pages.mutex.Lock()
	defer pages.mutex.Unlock()
	if _, found := pages.cache[number]; !found {
		pages.cache[number] = node
		pages.cachedBytes += node.bytes
	}
	for pages.cachedBytes > pages.capacityBytes {
		for other, candidate := range pages.cache {
			if !candidate.used.Swap(false) {
				pages.cachedBytes -= candidate.bytes
				delete(pages.cache, other)
				if pages.cachedBytes <= pages.capacityBytes {
					break
				}
			}
		}
	}
	return node
}

// appendEntry appends an entry after the one whose key is previous.
func appendEntry(encoded []byte, previous string, added entry, leaf bool) []byte {
	commonPrefixLength := 0
	for commonPrefixLength < len(previous) && commonPrefixLength < len(added.key) && previous[commonPrefixLength] == added.key[commonPrefixLength] {
		commonPrefixLength++
	}
	encoded = binary.AppendUvarint(binary.AppendUvarint(encoded, uint64(commonPrefixLength)), uint64(len(added.key)-commonPrefixLength))
	encoded = append(encoded, added.key[commonPrefixLength:]...)
	if !leaf {
		return binary.AppendUvarint(binary.AppendUvarint(encoded, uint64(added.page)), added.keys)
	}
	compressed := byte(0)
	if added.isCompressed {
		compressed = 1
	}
	encoded = binary.AppendUvarint(append(encoded, compressed), added.version)
	encoded = binary.AppendUvarint(encoded, uint64(added.length))
	if !isInline(added.length) {
		return binary.AppendUvarint(binary.BigEndian.AppendUint64(encoded, added.place.number), added.place.offset)
	}
	return append(encoded, added.logged...)
}

func encodeNode(node *treeNode) []byte {
	encoded := []byte{0}
	if node.leaf {
		encoded[0] = 1
	}
	previous := ""
	for _, added := range node.entries {
		encoded, previous = appendEntry(encoded, previous, added, node.leaf), added.key
	}
	return encoded
}

// A decoder reads the varints and bytes of data that a checksum covers.
type decoder struct {
	data []byte
	at   int
}

func (fields *decoder) uvarint() uint64 {
	value, n := binary.Uvarint(fields.data[fields.at:])
	fields.at += n
	return value
}

func (fields *decoder) bytes(length uint64) []byte {
	fields.at += int(length)
	return fields.data[fields.at-int(length) : fields.at]
}

func (pages *pager) find(root pageLink, key string) (item, bool) {
	for number := root.Number; root.Present; {
		node := pages.node(number)
		if !node.leaf {
			number = node.entries[node.childIndex(key)].page
			continue
		}
		if at := node.search(key); at < len(node.entries) && node.entries[at].key == key {
			return node.entries[at].item, true
		}
		break
	}
	return item{}, false
}

// walk yields the entries under root with keys from low on and, when bounded is set, before high, in key
// order or in reverse. It returns false once yield does.
func (pages *pager) walk(root pageLink, low, high string, bounded, reverse bool, yield func(*entry) bool) bool {
	if !root.Present {
		return true
	}
	node := pages.node(root.Number)
	first, end := node.search(low), len(node.entries)
	if bounded {
		end = node.search(high)
	}
	if !node.leaf {
		first, end = node.childIndex(low), max(end, 1)
	}
	for i := range max(end-first, 0) {
		at := first + i
		if reverse {
			at = end - 1 - i
		}
		if node.leaf && !yield(&node.entries[at]) || !node.leaf && !pages.walk(pageLink{node.entries[at].page, true}, low, high, bounded, reverse, yield) {
			return false
		}
	}
	return true
}

// A rewriter builds the next tree beside the present one, with pages from free while reuse is set and past
// pageCount otherwise. retired collects the pages that the next tree drops, and deadBytes counts, per value
// file, the bytes of the records it drops.
type rewriter struct {
	pages         *pager
	free, retired []uint32
	pageCount     uint32
	reuse         bool
	writer        valueWriter
	deadBytes     map[uint64]uint64
}

func (next *rewriter) allocate() uint32 {
	if next.reuse && len(next.free) > 0 {
		number := next.free[len(next.free)-1]
		next.free = next.free[:len(next.free)-1]
		return number
	}
	next.pageCount++
	return next.pageCount - 1
}

// allocateChain allocates pages until they hold length bytes, which may change as pages are taken.
func (next *rewriter) allocateChain(length func() int) []uint32 {
	chain := []uint32{next.allocate()}
	for len(chain)*pageDataBytes() < length() {
		chain = append(chain, next.allocate())
	}
	return chain
}

// write writes data to pages that it allocates and returns the first.
func (next *rewriter) write(data []byte) uint32 {
	chain := next.allocateChain(func() int { return len(data) })
	next.pages.writeChain(chain, data)
	return chain[0]
}

// split divides entries into nodes of at most a page. With appending set, which suits keys that arrive in order,
// it fills each node, and otherwise gives the nodes even shares. A node holds at least one entry, and an inner
// node at least two, so a long key's node takes more pages than one.
func split(entries []entry, leaf, appending bool) (nodes []*treeNode) {
	var sizes []int
	total, previous := 0, ""
	var scratch []byte
	for _, added := range entries {
		scratch = appendEntry(scratch[:0], previous, added, leaf)
		sizes, total, previous = append(sizes, len(scratch)), total+len(scratch), added.key
	}
	most := pageDataBytes() - 1
	target := most
	if total > most && !appending {
		target = total / ((total + most - 1) / most)
	}
	least := 1
	if !leaf {
		least = 2
	}
	start, size := 0, 0
	for i, added := range sizes {
		if i-start >= least && (size >= target && total > most || size+added > most) && len(sizes)-i >= least {
			nodes = append(nodes, &treeNode{leaf: leaf, entries: entries[start:i]})
			start, size = i, 0
		}
		// A node's first key is stored whole, so it takes more bytes than after the key before it.
		if i == start {
			added = len(appendEntry(nil, "", entries[i], leaf))
		}
		size += added
	}
	if len(entries) > 0 {
		nodes = append(nodes, &treeNode{leaf: leaf, entries: entries[start:]})
	}
	return nodes
}

// A child is an entry of an inner node that is being rewritten. node is set for a child that changed and awaits its
// write, and page and keys describe one that is unchanged.
type child struct {
	key  string
	page uint32
	keys uint64
	node *treeNode
}

// rewrite applies the changes from the cursor on that lie below high to the subtree under link, and returns
// the unwritten nodes that replace its root, which are none for a subtree that empties.
func (next *rewriter) rewrite(link pageLink, changes *cursor, high string, bounded bool) []*treeNode {
	old := &treeNode{leaf: true}
	if link.Present {
		old = next.pages.node(link.Number)
		next.retired = append(next.retired, old.chain...)
	}
	below := func(bound string, isBounded bool) bool {
		return changes.peek() != nil && (!isBounded || changes.peek().key < bound)
	}
	if old.leaf {
		var entries []entry
		at := 0
		appending := len(old.entries) > 0 && below(high, bounded) && changes.peek().key > old.entries[len(old.entries)-1].key
		for below(high, bounded) {
			changed := changes.peek()
			changes.advance()
			for at < len(old.entries) && old.entries[at].key < changed.key {
				entries, at = append(entries, old.entries[at]), at+1
			}
			if at < len(old.entries) && old.entries[at].key == changed.key {
				if held := old.entries[at]; !isInline(held.length) {
					next.deadBytes[held.place.number] += recordBytes(held.key, held.length)
				}
				at++
			}
			if !changed.isDeleted {
				added := entry{changed.key, changed.item}
				if !isInline(added.length) {
					added.place, added.logged = next.writer.add(added.key, added.logged), nil
				}
				entries = append(entries, added)
			}
		}
		return split(append(entries, old.entries[at:]...), true, appending)
	}
	var children []child
	for i, held := range old.entries {
		bound, isBounded := high, bounded
		if i+1 < len(old.entries) {
			bound, isBounded = old.entries[i+1].key, true
		}
		if !below(bound, isBounded) {
			children = append(children, child{key: held.key, page: held.page, keys: held.keys})
			continue
		}
		for j, node := range next.rewrite(pageLink{held.page, true}, changes, bound, isBounded) {
			// The first entry also holds keys below its own, so its key drops to the lowest of them.
			key := held.key
			if j > 0 || i == 0 {
				key = node.entries[0].key
			}
			if j == 0 {
				key = min(key, held.key)
			}
			children = append(children, child{key: key, node: node})
		}
	}
	// A node under a quarter of a page joins a sibling, so deletes leave no run of nearly empty nodes.
	for i := 0; i < len(children); i++ {
		if small := children[i].node; small == nil || len(children) == 1 || len(encodeNode(small)) >= pageBytes/4 {
			continue
		}
		left := min(i, len(children)-2)
		var entries []entry
		var leaf bool
		for _, sibling := range children[left : left+2] {
			node := sibling.node
			if node == nil {
				node = next.pages.node(sibling.page)
				next.retired = append(next.retired, node.chain...)
			}
			at := len(entries)
			entries, leaf = append(entries, node.entries...), node.leaf
			if !leaf {
				entries[at].key = sibling.key
			}
		}
		var resplit []child
		for j, node := range split(entries, leaf, false) {
			key := children[left].key
			if j > 0 {
				key = node.entries[0].key
			}
			resplit = append(resplit, child{key: key, node: node})
		}
		children = slices.Replace(children, left, left+2, resplit...)
		if len(resplit) == 1 {
			i = left - 1
		}
	}
	return split(next.writeChildren(children), false, false)
}

// writeChildren writes each child that changed and returns the entries of their parent.
func (next *rewriter) writeChildren(children []child) (entries []entry) {
	for _, held := range children {
		if held.node != nil {
			held.page = next.write(encodeNode(held.node))
			if held.node.leaf {
				held.keys = uint64(len(held.node.entries))
			}
			for _, under := range held.node.entries {
				held.keys += under.keys
			}
		}
		entries = append(entries, entry{held.key, item{page: held.page, keys: held.keys}})
	}
	return entries
}
