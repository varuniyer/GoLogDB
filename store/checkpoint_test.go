package store

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
)

// checkpointedTwice returns a disk whose store has a tree of several levels with free pages, changes that
// await a checkpoint, and the contents that it holds.
func checkpointedTwice(t *testing.T) (*memoryFileSystem, *Store, map[string]string) {
	t.Helper()
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d", Options{CacheBytes: 1 << 20, CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	for round := range 3 {
		for i := range 40 {
			put(t, store, fmt.Sprintf("key%03d", i*(round+1)%60), []byte(fmt.Sprintf("round %d of %d%0*d", round, i, 20*(i%20), 0)))
		}
		if round < 2 {
			if err := store.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
	}
	held, err := contents(store)
	if err != nil {
		t.Fatal(err)
	}
	return memory, store, held
}

// TestFailedCheckpoint fails each call of a checkpoint in turn, once and then for every later call of its
// name. The store must keep its contents, and a restart and a power cut must find every commit.
func TestFailedCheckpoint(t *testing.T) {
	memory, store, _ := checkpointedTwice(t)
	before := maps.Clone(memory.counts)
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	points := 0
	for _, injection := range injections {
		for _, repeating := range []bool{false, true} {
			for nth := range memory.counts[injection.name] - before[injection.name] {
				disk, failing, want := checkpointedTwice(t)
				first, injected := disk.counts[injection.name]+nth, injection.fault
				disk.inject = func(faultCall call) *fault {
					if faultCall.name == injection.name && (faultCall.index == first || repeating && faultCall.index > first) {
						return &injected
					}
					return nil
				}
				points++
				where := fmt.Sprintf("%s, call %d of its name, repeating %v", injection.label, nth, repeating)
				failing.Checkpoint()
				disk.inject = nil
				if found, err := contents(failing); err == nil && !maps.Equal(found, want) {
					t.Fatalf("%s: the store holds %s and held %s", where, short(found), short(want))
				}
				if err := commitStep(failing, step{changes: []change{{key: "after", value: []byte("fault")}}}); err == nil {
					want["after"] = "fault"
					if err := failing.Checkpoint(); err != nil && failing.failed == nil {
						t.Fatalf("%s: the next checkpoint returned %v", where, err)
					}
				}
				failing.Close()
				disk.restarted()
				if _, err := recovered(disk.volatile(), []map[string]string{want}); err != nil {
					t.Fatalf("%s, then a restart: %v", where, err)
				}
				// A power cut keeps the durable bytes alone, or a part of the rest.
				base := disk.powerCutBaseAfter(disk.operationCount())
				base.states(rand.New(rand.NewPCG(uint64(points), 9)), 16, func(files map[string][]byte, description string) {
					if _, err := recovered(files, []map[string]string{want}); err != nil {
						t.Fatalf("%s, then a power cut that left [%s]: %v", where, description, err)
					}
				})
			}
		}
	}
	t.Logf("A fault ran at %d points of a checkpoint.", points)
}

// TestDamagedTree flips a bit in each byte of a tree's file in turn. The store must refuse the file or hold
// what it held, and a read must return an error or the right contents.
func TestDamagedTree(t *testing.T) {
	memory, store, want := checkpointedTwice(t)
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	files := memory.volatile()
	refused := 0
	for offset := range files[treeName] {
		damaged := newMemoryFileSystem(files)
		damaged.names[treeName].data[offset] ^= 1 << (offset % 8)
		summary, verifyErr := verifyOn(newMemoryFileSystem(damaged.volatile()), "d", treeName)
		opened, err := openOn(damaged, "d")
		if err != nil {
			// A damaged newer root slot gives way to the older one, whose log the store has trimmed, so the open fails.
			refused++
			continue
		}
		found, err := contents(opened)
		if err != nil {
			refused++
			if verifyErr == nil {
				t.Fatalf("byte %d: verify returned %v for a store whose read fails with %v", offset, summary, err)
			}
			continue
		}
		if !maps.Equal(found, want) {
			t.Fatalf("byte %d of %d: the store holds %s and held %s", offset, len(files[treeName]), short(found), short(want))
		}
	}
	if refused == 0 {
		t.Fatal("no damage was refused")
	}
	t.Logf("The store refused %d of %d damaged bytes and read the rest as before.", refused, len(files[treeName]))
}

// TestAFailedReadOfARootSlotFailsTheOpen fails the read of each root slot and requires the open to return that
// error, because the other slot's checkpoint may name pages that hold another's by now.
func TestAFailedReadOfARootSlotFailsTheOpen(t *testing.T) {
	memory, _, _ := checkpointedTwice(t)
	files := memory.volatile()
	for slot := range 2 {
		disk := newMemoryFileSystem(files)
		disk.inject = func(faultCall call) *fault {
			if faultCall.name == "readat" && faultCall.index == slot {
				return &fault{err: errDiskFault}
			}
			return nil
		}
		if _, err := openOn(disk, "d"); !errors.Is(err, errDiskFault) {
			t.Errorf("a failed read of slot %d gave %v", slot, err)
		}
		if !slices.Equal(disk.volatile()[treeName], files[treeName]) {
			t.Errorf("the failed open changed the tree")
		}
	}
}

// TestCheckpointSizesTheFreeListWithRetiredPages checks a list and table that end one byte past a page unless
// the chain is sized for the retired pages too.
func TestCheckpointSizesTheFreeListWithRetiredPages(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, deleted := range []string{"", strings.Repeat("d", 471)} {
		if err := store.Update(func(transaction *Transaction) error {
			for i := range 3800 {
				transaction.Put(fmt.Appendf(nil, "k%06d", i), []byte("0123456789"))
			}
			if deleted != "" {
				transaction.Delete([]byte(deleted))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	meta, _ := store.pages.readChain(store.root.Meta.Number)
	if want := encodeMeta(store.free, store.valueFiles, store.deleted.encode()); !bytes.Equal(meta, want) {
		t.Fatalf("the checkpoint holds %d bytes of its free list and table, want %d", len(meta), len(want))
	}
}

func TestWriteChainRejectsAChainShorterThanItsData(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if func() (err error) {
		defer guard(&err)
		store.pages.writeChain([]uint32{2}, make([]byte, pageDataBytes()+1))
		return nil
	}() == nil {
		t.Fatal("writeChain dropped the last byte and reported no error")
	}
}

// TestCheckpointIfDue requires a call below the bound to leave the segment as it is, and one call to return both
// the error of the last background checkpoint and the failure to start the next.
func TestCheckpointIfDue(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d", Options{CacheBytes: 1 << 20, CheckpointBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	put(t, store, "a", []byte("v"))
	if err := store.CheckpointIfDue(); err != nil || store.segment != 0 {
		t.Fatalf("below the bound, CheckpointIfDue returned %v at segment %d", err, store.segment)
	}
	store.options.CheckpointBytes = 1
	// The background checkpoint fails at the removal of the segment that it trims.
	memory.inject = func(faultCall call) *fault {
		if faultCall.name == "remove" {
			return &fault{err: errDiskFault}
		}
		return nil
	}
	if err := store.CheckpointIfDue(); err != nil {
		t.Fatal(err)
	}
	// The lock is free once the checkpoint ends.
	store.checkpointing.Lock()
	store.checkpointing.Unlock()
	put(t, store, "b", []byte("v"))
	memory.inject = func(faultCall call) *fault {
		if faultCall.name == "open" {
			return &fault{err: errNoSpace}
		}
		return nil
	}
	if err := store.CheckpointIfDue(); !errors.Is(err, errDiskFault) || !errors.Is(err, errNoSpace) {
		t.Errorf("CheckpointIfDue returned %v", err)
	}
}

// TestUpdateCheckpointsAtTwiceTheBound commits through Update alone until the changes in memory pass twice the bound.
func TestUpdateCheckpointsAtTwiceTheBound(t *testing.T) {
	store, err := openOn(newMemoryFileSystem(nil), "d", Options{CacheBytes: 1 << 20, CheckpointBytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	put(t, store, "a", make([]byte, 1000))
	put(t, store, "b", make([]byte, 1000))
	if store.segment != 0 {
		t.Fatalf("the store checkpointed below twice the bound, at segment %d", store.segment)
	}
	put(t, store, "c", nil)
	if store.segment != 1 {
		t.Errorf("the store is at segment %d past twice the bound", store.segment)
	}
}

// TestVerifyRefusesAWrongTree rewrites pages of a tree with valid checksums and requires that verify names what
// is wrong.
func TestVerifyRefusesAWrongTree(t *testing.T) {
	memory, store, _ := checkpointedTwice(t)
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	files := memory.volatile()
	for message, damage := range map[string]func(pages *pager, root *rootRecord){
		"out of order": func(pages *pager, root *rootRecord) {
			node := pages.node(root.Root.Number)
			for !node.leaf {
				node = pages.node(node.entries[0].page)
			}
			node.entries[0].key, node.entries[1].key = node.entries[1].key, node.entries[0].key
			pages.writeChain(node.chain, encodeNode(node))
		},
		"keys under the key": func(pages *pager, root *rootRecord) {
			node := pages.node(root.Root.Number)
			node.entries[0].keys++
			pages.writeChain(node.chain, encodeNode(node))
		},
		"used twice": func(pages *pager, root *rootRecord) {
			node := pages.node(root.Root.Number)
			node.entries[1].page = node.entries[0].page
			pages.writeChain(node.chain, encodeNode(node))
		},
		"neither used nor free": func(pages *pager, root *rootRecord) { root.Pages++ },
		"outside the live records": func(pages *pager, root *rootRecord) {
			var first *valuePlace
			var found bool
			pages.walk(root.Root, "", "", false, false, func(held *entry) bool {
				if held.place == nil {
					return true
				}
				if first == nil {
					first = held.place
					return true
				}
				for number := root.Root.Number; !found; {
					node := pages.node(number)
					if !node.leaf {
						number = node.entries[node.childIndex(held.key)].page
						continue
					}
					node.entries[node.search(held.key)].place = first
					pages.writeChain(node.chain, encodeNode(node))
					found = true
				}
				return false
			})
		},
		"live bytes that the tree does not name": func(pages *pager, root *rootRecord) {
			free, valueFiles, deleted := pages.readMeta(*root)
			valueFiles[0].deadBytes--
			_, chain := pages.readChain(root.Meta.Number)
			pages.writeChain(chain, encodeMeta(free, valueFiles, deleted.encode()))
		},
	} {
		damaged := newMemoryFileSystem(files)
		tree, err := damaged.OpenFile(treeName, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		pages := newPager(damaged, "d", tree, 1<<20)
		root, _, err := readRoot(pages)
		if err != nil {
			t.Fatal(err)
		}
		damage(pages, &root)
		if err := writeRoot(pages, root); err != nil {
			t.Fatal(err)
		}
		if summary, err := verifyOn(newMemoryFileSystem(damaged.volatile()), "d", treeName); err == nil || !strings.Contains(err.Error(), message) {
			t.Errorf("%s: verify returned %v, %v", message, summary, err)
		}
	}
}
