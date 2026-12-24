package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"slices"
)

const treeName = "data.btree"

// temporaryTreeName is the name under which a copy or a backup writes a tree before it takes treeName.
const temporaryTreeName = treeName + ".tmp"

var rootMagic = [4]byte{'G', 'L', 'B', '3'}

// A rootRecord is a checkpoint: the tree's root page, the pages of the file that it covers, and the first page of its
// meta data (free list, value files, and deleted keys). The log from Segment on follows it, where Checksum and
// Sequence are the chained checksum and sequence number at Segment's start. It lies in page Generation modulo 2.
type rootRecord struct {
	Magic             [4]byte
	Generation        uint64
	Root              pageLink
	Pages             uint32
	Meta              pageLink
	Segment, Checksum uint32
	Sequence          uint64
}

// readRoot returns the newer of the two root slots that verify, and found is false for a file without one.
// A failed read is an error, because the older slot's pages may hold another checkpoint's by now.
func readRoot(pages *pager) (root rootRecord, found bool, err error) {
	for slot := range uint32(2) {
		_, data, err := pages.readPage(slot)
		var held rootRecord
		if errors.As(err, new(damagedPage)) {
			continue
		}
		if err != nil {
			return root, false, err
		}
		if _, err := binary.Decode(data, binary.BigEndian, &held); err != nil {
			continue
		}
		if held.Magic == rootMagic && held.Generation > root.Generation {
			root, found = held, true
		}
	}
	return root, found, nil
}

func rootPage(root rootRecord) (number uint32, page []byte) {
	number = uint32(root.Generation % 2)
	data, _ := binary.Append(nil, binary.BigEndian, root)
	return number, encodePage(number, pageLink{}, data)
}

func writeRoot(pages *pager, root rootRecord) error {
	number, page := rootPage(root)
	if _, err := pages.file.WriteAt(page, int64(number)*int64(pageBytes)); err != nil {
		return err
	}
	return pages.file.Sync()
}

func encodeMeta(free []uint32, valueFiles []valueFile, deleted []byte) []byte {
	encoded := binary.AppendUvarint(nil, uint64(len(free)))
	for _, number := range free {
		encoded = binary.BigEndian.AppendUint32(encoded, number)
	}
	encoded = binary.AppendUvarint(encoded, uint64(len(valueFiles)))
	for _, held := range valueFiles {
		encoded = binary.BigEndian.AppendUint64(encoded, held.number)
		encoded = binary.AppendUvarint(binary.AppendUvarint(encoded, held.size), held.deadBytes)
	}
	return append(encoded, deleted...)
}

func (pages *pager) readMeta(root rootRecord) (free []uint32, valueFiles []valueFile, deleted *deletedKeys) {
	deleted = newDeletedKeys()
	if !root.Meta.Present {
		return nil, nil, deleted
	}
	data, _ := pages.readChain(root.Meta.Number)
	fields := decoder{data: data}
	for range fields.uvarint() {
		free = append(free, binary.BigEndian.Uint32(fields.bytes(4)))
	}
	for range fields.uvarint() {
		valueFiles = append(valueFiles, valueFile{binary.BigEndian.Uint64(fields.bytes(8)), fields.uvarint(), fields.uvarint()})
	}
	deleted.minimum = fields.uvarint()
	for fields.at < len(data) {
		key := string(fields.bytes(fields.uvarint()))
		sequence := fields.uvarint()
		deleted.keys.set(key, item{version: sequence})
		deleted.queue = append(deleted.queue, deletion{key, sequence})
	}
	return free, valueFiles, deleted
}

// freeze sets the changes in memory aside for a checkpoint whose log starts at segment. The caller holds
// writing, or no other goroutine has the store.
func (store *Store) freeze(segment uint32) {
	store.frozenRoot = rootRecord{Magic: rootMagic, Segment: segment, Checksum: store.chainedChecksum, Sequence: store.sequence}
	store.frozenDeleted = store.deleted.encode()
	store.reading.Lock()
	store.frozen, store.delta = store.delta, newIndex()
	store.reading.Unlock()
}

// beingRead reports whether a replica copies the checkpoint or another open of the tree holds a shared lock.
// Free pages, value files, and old segments must stay as they are meanwhile.
func (store *Store) beingRead() bool {
	store.holding.Lock()
	defer store.holding.Unlock()
	for retention := range store.retentions {
		if retention.root != nil {
			return true
		}
	}
	return store.files.Shared(store.pages.file)
}

// merge writes the frozen changes into a new tree beside the present one, publishes it, and trims the log. The caller
// holds checkpointing. A failed write leaves the changes frozen for a later attempt, and a failed sync stops the store.
func (store *Store) merge() (err error) {
	// A store whose sync failed stops syncing files.
	store.writing.Lock()
	err = store.failed
	store.writing.Unlock()
	if err != nil || store.frozen == nil {
		return err
	}
	defer guard(&err)
	if err := store.reclaim(); err != nil {
		return err
	}
	next := &rewriter{pages: store.pages, free: slices.Clone(store.free), pageCount: store.root.Pages, reuse: !store.beingRead(),
		writer: valueWriter{pages: store.pages}, deadBytes: map[uint64]uint64{}}
	published := false
	defer func() {
		if next.writer.file != nil {
			next.writer.file.Close()
			// A checkpoint that fails before it writes its root leaves its value file unnamed by any root.
			if !published {
				store.files.Remove(valuePath(store.directory, next.writer.number))
			}
		}
	}()
	frozenKeys := store.frozen.clone()
	// The mostly dead value files are collected, and the small ones once they are due to merge: each value that the
	// tree still holds there moves to this checkpoint's file.
	var collected, small []valueFile
	smallLiveBytes := uint64(0)
	for _, held := range store.valueFiles {
		switch {
		case 2*held.deadBytes > held.size:
			collected = append(collected, held)
		case 2*held.liveBytes() < valueFileTarget:
			small, smallLiveBytes = append(small, held), smallLiveBytes+held.liveBytes()
		}
	}
	if len(small) > 1 && (smallLiveBytes >= valueFileTarget || len(small) > mostSmallValueFiles) {
		collected = append(collected, small...)
	}
	// The merge starts no further file once budget bytes have moved. A damaged record and the values after it
	// in its file stay where they are.
	budget := store.options.CheckpointBytes
	for _, held := range collected {
		if budget <= 0 {
			break
		}
		opened, err := store.pages.openValueFile(held.number)
		check(err)
		records := bufio.NewReaderSize(io.NewSectionReader(opened, 0, int64(held.size)), 1<<20)
		for offset := uint64(0); offset < held.size; {
			var checksum [4]byte
			_, err := io.ReadFull(records, checksum[:])
			keyBytes, keyErr := binary.ReadUvarint(records)
			length, lengthErr := binary.ReadUvarint(records)
			err = errors.Join(err, keyErr, lengthErr)
			var key, value []byte
			if err == nil && keyBytes <= held.size && length <= held.size {
				key, value = make([]byte, keyBytes), make([]byte, length)
				if _, err = io.ReadFull(records, key); err == nil {
					_, err = io.ReadFull(records, value)
				}
			}
			// A failed read of the file fails the checkpoint, and any other failure is damage.
			if errors.As(err, new(*os.PathError)) {
				check(err)
			}
			record := valueRecord(string(key), value)
			if err != nil || key == nil || binary.BigEndian.Uint32(checksum[:]) != valueChecksum(held.number, offset, record[4:]) {
				break
			}
			if current, found := store.pages.find(store.root.Root, string(key)); found && current.place != nil && *current.place == (valuePlace{held.number, offset}) {
				if _, changed := frozenKeys.find(string(key)); !changed {
					current.logged, current.place = value, nil
					frozenKeys.set(string(key), current)
					budget -= len(value)
				}
			}
			offset += uint64(len(record))
		}
	}
	root := store.frozenRoot
	root.Generation, root.Root = store.root.Generation+1, store.root.Root
	if keyCursor := frozenKeys.openCursor("", "", false, false); keyCursor.peek() != nil {
		nodes := next.rewrite(store.root.Root, keyCursor, "", false)
		for len(nodes) > 1 {
			var children []child
			for _, node := range nodes {
				children = append(children, child{key: node.entries[0].key, node: node})
			}
			nodes = split(next.writeChildren(children), false, false)
		}
		switch {
		case len(nodes) == 0:
			root.Root = pageLink{}
		case nodes[0].leaf || len(nodes[0].entries) > 1:
			root.Root = pageLink{next.write(encodeNode(nodes[0])), true}
		default:
			// An inner node with one child adds a level and no choice, so the child takes its place.
			number := nodes[0].entries[0].page
			for node := next.pages.node(number); !node.leaf && len(node.entries) == 1; node = next.pages.node(number) {
				next.retired = append(next.retired, node.chain...)
				number = node.entries[0].page
			}
			root.Root = pageLink{number, true}
		}
	}
	var valueFiles []valueFile
	var emptied []uint64
	for _, held := range store.valueFiles {
		if held.deadBytes += next.deadBytes[held.number]; held.deadBytes == held.size {
			emptied = append(emptied, held.number)
		} else {
			valueFiles = append(valueFiles, held)
		}
	}
	if next.writer.file != nil {
		valueFiles = append(valueFiles, valueFile{number: next.writer.number, size: next.writer.size})
	}
	if store.root.Meta.Present {
		_, chain := store.pages.readChain(store.root.Meta.Number)
		next.retired = append(next.retired, chain...)
	}
	// The list on disk holds every page that the new tree leaves unused, because a new process reads no
	// earlier tree. The pages of the list are taken before it is written, and taking them only shortens it.
	listed := func() []byte {
		free := slices.Concat(next.free, next.retired)
		for _, earlier := range store.retired {
			free = append(free, earlier.pages...)
		}
		return encodeMeta(free, valueFiles, store.frozenDeleted)
	}
	chain := next.allocateChain(func() int { return len(listed()) })
	store.pages.writeChain(chain, listed())
	root.Meta, root.Pages = pageLink{chain[0], true}, next.pageCount
	// The value file and its name are durable before the root that names it.
	if next.writer.file != nil {
		if err = next.writer.buffered.Flush(); err == nil {
			err = next.writer.file.Sync()
		}
		if err == nil {
			err = store.files.SyncDirectory(store.directory)
		}
	}
	if err == nil {
		err = store.pages.file.Sync()
	}
	if err == nil {
		published = true
		err = writeRoot(store.pages, root)
	}
	store.writing.Lock()
	defer store.writing.Unlock()
	if err != nil {
		store.failed = err
		return err
	}
	store.reading.Lock()
	store.root, store.free, store.frozen = root, next.free, nil
	store.reading.Unlock()
	store.valueFiles = valueFiles
	if len(emptied) > 0 {
		store.retiredFiles = append(store.retiredFiles, retiredValues{root.Generation, emptied})
	}
	if len(next.retired) > 0 {
		store.retired = append(store.retired, retiredPages{root.Generation, next.retired})
	}
	if err := store.reclaim(); err != nil || store.beingRead() {
		return err
	}
	// Each reader of the log starts at keep or after it.
	segments, err := logSegments(store.files, store.directory)
	if err != nil {
		return err
	}
	keep, retained := store.root.Segment, int64(0)
	for _, segment := range slices.Backward(segments) {
		if segment >= store.root.Segment {
			continue
		}
		opened, err := store.files.OpenFile(store.path(segment), os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		size, err := opened.Seek(0, io.SeekEnd)
		opened.Close()
		if err != nil {
			return err
		}
		if retained += size; retained > store.options.LogRetainBytes {
			break
		}
		keep = segment
	}
	store.holding.Lock()
	for retention := range store.retentions {
		if retention.segment != nil {
			keep = min(keep, *retention.segment)
		}
	}
	store.holding.Unlock()
	for _, segment := range segments {
		if segment < keep {
			if err := store.files.Remove(store.path(segment)); err != nil {
				return err
			}
		}
	}
	return nil
}

// retiredPages are pages that the tree of a generation left, which a read of an earlier tree may reach.
type retiredPages struct {
	generation uint64
	pages      []uint32
}

// retiredValues are value files that the tree of a generation no longer names.
type retiredValues struct {
	generation uint64
	files      []uint64
}

// reclaim frees the retired pages that every read has left, and removes the retired value files unless a
// copy of a checkpoint may still read one. The caller holds checkpointing.
func (store *Store) reclaim() error {
	// Every read of the store reaches a generation at or above the lowest that is pinned.
	store.holding.Lock()
	oldest := store.root.Generation
	for generation := range store.pinned {
		oldest = min(oldest, generation)
	}
	store.holding.Unlock()
	for len(store.retired) > 0 && store.retired[0].generation <= oldest {
		store.free = append(store.free, store.retired[0].pages...)
		store.retired = store.retired[1:]
	}
	for len(store.retiredFiles) > 0 && store.retiredFiles[0].generation <= oldest && !store.beingRead() {
		for _, number := range store.retiredFiles[0].files {
			store.pages.mutex.Lock()
			if opened, held := store.pages.openValueFiles[number]; held {
				opened.Close()
				delete(store.pages.openValueFiles, number)
			}
			store.pages.mutex.Unlock()
			if err := store.files.Remove(valuePath(store.directory, number)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		store.retiredFiles = store.retiredFiles[1:]
	}
	return nil
}

// rotate moves the log to segment and freezes the changes so far. The caller holds checkpointing and writing, and
// the log ends at a marker. The store refuses commits after a failed sync of the new segment's name.
func (store *Store) rotate(segment uint32) error {
	if store.failed != nil {
		return store.failed
	}
	opened, err := store.files.OpenFile(store.path(segment), os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err := store.files.SyncDirectory(store.directory); err != nil {
		opened.Close()
		store.failed = err
		return err
	}
	store.reading.Lock()
	ended := store.log
	store.log, store.segment, store.size = opened, segment, 0
	store.notify()
	store.reading.Unlock()
	if err := ended.Close(); err != nil {
		return err
	}
	store.freeze(segment)
	return nil
}

// Checkpoint writes every change in memory into the tree and trims the log. It starts a segment after a marker,
// so only a primary calls it, and AppendLog checkpoints a replica.
func (store *Store) Checkpoint() error {
	store.checkpointing.Lock()
	defer store.checkpointing.Unlock()
	if err := store.merge(); err != nil {
		return err
	}
	store.writing.Lock()
	err := store.failed
	if err == nil && store.delta.count > 0 {
		err = store.rotate(store.segment + 1)
	}
	store.writing.Unlock()
	if err != nil {
		return err
	}
	return store.merge()
}

func (store *Store) due(times int) bool {
	store.reading.RLock()
	defer store.reading.RUnlock()
	return store.delta.bytes >= times*store.options.CheckpointBytes
}

func (store *Store) finishCheckpoint() {
	err := store.merge()
	store.writing.Lock()
	store.checkpointError = err
	store.writing.Unlock()
	store.checkpointing.Unlock()
}

// CheckpointIfDue starts a checkpoint beside the caller when one is due and returns the error of an earlier one.
func (store *Store) CheckpointIfDue() error {
	store.writing.Lock()
	defer store.writing.Unlock()
	err := store.checkpointError
	store.checkpointError = nil
	if store.failed != nil {
		return store.failed
	}
	if !store.due(1) && store.size < int64(store.options.CheckpointBytes) || !store.checkpointing.TryLock() {
		return err
	}
	if store.frozen == nil {
		if failed := store.rotate(store.segment + 1); failed != nil {
			store.checkpointing.Unlock()
			return errors.Join(err, failed)
		}
	}
	go store.finishCheckpoint()
	return err
}
