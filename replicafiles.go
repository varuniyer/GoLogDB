package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// A replica's data directory holds these two files besides its log and role file. The identity is the replica's
// name in the primary's table of acknowledgments, and the synchronous state file holds the last state that the primary reported. The identity file is named follower-identity.
const (
	identityFile         = "follower-identity"
	synchronousStateFile = "synchronous-state"
)

// writeSyncedFile writes content to a file that flag opens and returns once the content is synced.
func writeSyncedFile(name string, flag int, content []byte) error {
	created, err := os.OpenFile(name, flag|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = created.Write(content)
	if err == nil {
		err = created.Sync()
	}
	if closed := created.Close(); err == nil {
		err = closed
	}
	return err
}

// syncDirectory syncs a directory, which makes the names in it durable.
func syncDirectory(directory string) error {
	opened, err := os.Open(directory)
	if err != nil {
		return err
	}
	err = opened.Sync()
	opened.Close()
	return err
}

// replaceFile makes the file name in directory hold content once the call returns, whole or as it was before.
func replaceFile(directory, name string, content []byte) error {
	temporary := filepath.Join(directory, name+".tmp")
	if err := writeSyncedFile(temporary, os.O_TRUNC, content); err != nil {
		return err
	}
	if err := os.Rename(temporary, filepath.Join(directory, name)); err != nil {
		return err
	}
	return syncDirectory(directory)
}

// loadIdentity returns the replica's identity, which its first call makes and every later call reads.
func loadIdentity(directory string) ([]byte, error) {
	name := filepath.Join(directory, identityFile)
	held, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		identity := randomBytes(identityBytes)
		return identity, replaceFile(directory, identityFile, []byte(hex.EncodeToString(identity)+"\n"))
	}
	if err != nil {
		return nil, err
	}
	digits, ended := strings.CutSuffix(string(held), "\n")
	identity, err := hex.DecodeString(digits)
	if err != nil || !ended || len(identity) != identityBytes {
		return nil, fmt.Errorf("%s holds %q, and an identity is %d hexadecimal digits and a line end", name, held, 2*identityBytes)
	}
	return identity, nil
}

// A synchronousState is what the primary last told a replica about its place in the primary's count: the
// replica's state, the number of replicas that writes wait for, the number that the primary counts, and the
// sequence number of the replica's log at that reply.
type synchronousState struct {
	state    byte
	required uint32
	counted  uint32
	sequence uint64
}

// readSynchronousState returns the synchronous state file's content, and found is false for a directory without the file.
func readSynchronousState(directory string) (state synchronousState, found bool, err error) {
	name := filepath.Join(directory, synchronousStateFile)
	held, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return state, false, nil
	}
	if err != nil {
		return state, false, err
	}
	numbers := strings.Fields(string(held))
	var parsed [4]uint64
	valid := len(numbers) == 4 && strings.HasSuffix(string(held), "\n") && strings.Count(string(held), "\n") == 1
	for i := 0; valid && i < 4; i++ {
		var err error
		parsed[i], err = strconv.ParseUint(numbers[i], 10, 64)
		valid = err == nil
	}
	if !valid || parsed[0] > 2 || parsed[1] > math.MaxUint32 || parsed[2] > math.MaxUint32 {
		return synchronousState{}, false, fmt.Errorf("%s holds %q, and the file holds the state 0 to 2, two counts, and a sequence number on one line", name, held)
	}
	state = synchronousState{state: byte(parsed[0]), required: uint32(parsed[1]), counted: uint32(parsed[2]), sequence: parsed[3]}
	return state, true, nil
}

// writeSynchronousState replaces the synchronous state file with state.
func writeSynchronousState(directory string, state synchronousState) error {
	return replaceFile(directory, synchronousStateFile, fmt.Appendf(nil, "%d %d %d %d\n", state.state, state.required, state.counted, state.sequence))
}
