package store

import (
	"bytes"
	"testing"
)

// TestDamagedValue flips one bit of a stored value under a running store. A get of that key and a scan
// over it must return an error, other keys must still read, and a compaction must fail and leave the
// directory as it was, so the damaged value never gets a valid checksum.
func TestDamagedValue(t *testing.T) {
	memory := newMemoryFileSystem(nil)
	store, err := openOn(memory, "d")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if err := commitStep(store, step{changes: []change{{key: key, value: []byte("the value of " + key)}}}); err != nil {
			t.Fatal(err)
		}
	}
	memory.mutex.Lock()
	data := memory.names["00000000.log"].data
	at := bytes.Index(data, []byte("the value of b"))
	data[at+4] ^= 0x10
	memory.mutex.Unlock()
	get := func(key string) (string, error) {
		var value []byte
		err := store.View(func(reader Reader) (err error) {
			value, _, _, err = reader.Get([]byte(key))
			return err
		})
		return string(value), err
	}
	if value, err := get("b"); err == nil {
		t.Errorf("a get of the damaged value returned %q and no error", value)
	}
	if value, err := get("a"); err != nil || value != "the value of a" {
		t.Errorf("a get of an undamaged value returned %q, %v", value, err)
	}
	if _, err := contents(store); err == nil {
		t.Error("a scan over the damaged value returned no error")
	}
	before := memory.volatile()
	if err := store.Compact(); err == nil {
		t.Error("a compaction copied the damaged value and returned no error")
	}
	after := memory.volatile()
	if len(after) != 1 || !bytes.Equal(after["00000000.log"], before["00000000.log"]) {
		t.Errorf("the failed compaction left %d files", len(after))
	}
	if err := commitStep(store, step{changes: []change{{key: "d", value: []byte("later")}}}); err != nil {
		t.Errorf("a commit after the failed compaction returned %v", err)
	}
	if _, err := openGuarded(newMemoryFileSystem(memory.volatile()), "d"); err == nil {
		t.Error("a new store opened the damaged log without an error")
	}
}
