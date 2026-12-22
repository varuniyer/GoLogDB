package store

import (
	"bytes"
	"maps"
	"slices"
	"testing"
)

// FuzzChunk fuzzes the chunk that a follower of three commits appends (see docs/durability.md).
func FuzzChunk(f *testing.F) {
	valid := validLog()
	models, ends, _ := referenceReplay(valid)
	held := ends[6]
	f.Add(valid[held:])
	f.Add(valid[held:ends[7]])
	f.Add(valid[held:ends[8]])
	f.Add(valid[held : len(valid)-1])
	f.Add(valid[held+1:])
	f.Add(append(bytes.Clone(valid[held:ends[7]]), 0))
	f.Add([]byte{})
	f.Add(make([]byte, 64))
	f.Add(encodeMarker(0))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 1, 2, 3, 4, 5})
	f.Fuzz(func(t *testing.T, chunk []byte) {
		memory := newMemoryFileSystem(map[string][]byte{"00000000.log": valid[:held]})
		follower, err := openOn(memory, "f")
		if err != nil {
			t.Fatal(err)
		}
		writes, size, before := memory.counts["write"], follower.size, bytes.Clone(logOf(memory, follower))
		combined := append(bytes.Clone(valid[:held]), chunk...)
		combinedModels, combinedEnds, _ := referenceReplay(combined)
		whole := slices.Index(combinedEnds, len(combined))
		err = follower.AppendLog(chunk)
		if (whole >= 0) != (err == nil) {
			t.Fatalf("the reference reading finds the records whole: %v, and AppendLog returned %v", whole >= 0, err)
		}
		found, readErr := contents(follower)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if err != nil {
			if memory.counts["write"] != writes || follower.size != size || !bytes.Equal(logOf(memory, follower), before) || !maps.Equal(found, models[6]) {
				t.Fatalf("a refused chunk of %d bytes changed the follower", len(chunk))
			}
			return
		}
		if !maps.Equal(found, combinedModels[whole]) || !bytes.Equal(logOf(memory, follower), combined) {
			t.Fatalf("after a chunk of %d bytes the follower holds %s and the records hold %s", len(chunk), short(found), short(combinedModels[whole]))
		}
		again, err := openOn(newMemoryFileSystem(memory.volatile()), "f")
		if err != nil {
			t.Fatal(err)
		}
		if reopened, _ := contents(again); !maps.Equal(reopened, found) {
			t.Fatalf("after a restart the follower holds %s and held %s", short(reopened), short(found))
		}
	})
}
