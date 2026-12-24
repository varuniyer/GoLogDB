package store

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// maxDictionaryBytes is the size of deflate's window, so a longer dictionary would give its first bytes no use.
const maxDictionaryBytes = 32 << 10

// ErrDictionary wraps the errors that a dictionary causes by its number or its size.
var ErrDictionary = errors.New("the compression dictionary breaks the rules of its number and size")

// dictionaryKey returns the key that holds the dictionary with a number, which is a zero byte and the number in 4 bytes.
func dictionaryKey(number uint32) string {
	return string(binary.BigEndian.AppendUint32([]byte{0}, number))
}

// dictionaryNumber returns the number that a dictionary key holds.
func dictionaryNumber(key string) uint32 { return binary.BigEndian.Uint32([]byte(key[1:])) }

func isDictionaryKey(key string) bool { return len(key) == 5 && key[0] == 0 }

// SetCompressionDictionary stores the dictionary with a number, and ErrDictionary wraps the error for a number or a
// size that breaks the rules of docs/format.md.
func (transaction *Transaction) SetCompressionDictionary(number uint32, dictionary []byte) error {
	if number == 0 || len(dictionary) == 0 || len(dictionary) > maxDictionaryBytes {
		return fmt.Errorf("a dictionary needs a number of at least 1 and a size of 1 to %d bytes: %w", maxDictionaryBytes, ErrDictionary)
	}
	highest := transaction.store.current().highestDictionary()
	for _, currentChange := range transaction.changes {
		if isDictionaryKey(currentChange.key) {
			highest = max(highest, dictionaryNumber(currentChange.key))
		}
	}
	if number <= highest {
		return fmt.Errorf("the dictionary number %d must exceed the stored number %d: %w", number, highest, ErrDictionary)
	}
	transaction.Put([]byte(dictionaryKey(number)), dictionary)
	return nil
}

// highestDictionary returns the number of the highest-numbered dictionary that the store holds, which is 0 for a store without one.
func (state snapshot) highestDictionary() uint32 {
	for key := range state.ascend("", "\x01", true, true) {
		if isDictionaryKey(key) {
			return dictionaryNumber(key)
		}
		break
	}
	return 0
}

// dictionary returns the dictionary with a number, which it reads once and keeps.
func (state snapshot) dictionary(number uint32) (dictionary []byte, err error) {
	if kept, ok := state.store.dictionaries.Load(number); ok {
		return kept.([]byte), nil
	}
	key := dictionaryKey(number)
	held, found := state.find(key)
	if !found || held.isCompressed {
		return nil, fmt.Errorf("the store holds no dictionary numbered %d", number)
	}
	if dictionary, err = state.appendStored(nil, key, held); err != nil {
		return nil, err
	}
	state.store.dictionaries.Store(number, dictionary)
	return dictionary, nil
}
