package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// A value longer than 512 bytes, or half a page where that is less, lives in a value file instead of its leaf.
func isInline(length uint32) bool { return int(length) <= min(512, pageBytes/2) }

// A file with fewer live bytes than half of valueFileTarget is small. The small files merge once they hold
// valueFileTarget live bytes together or number more than mostSmallValueFiles, so the files stay few. Both are
// variables so that a test can lower them.
var valueFileTarget, mostSmallValueFiles = uint64(64 << 20), 100

// A checkpoint writes its large values to one new value file with a random number, so its name is unique across
// stores. It is immutable once a root names it. A record is a CRC-32C of the file's number, the record's offset,
// and the rest, which is the uvarint lengths of the key and value, the key, and the value.
type valueFile struct {
	number, size, deadBytes uint64
}

func (held valueFile) liveBytes() uint64 { return held.size - held.deadBytes }

func valuePath(directory string, number uint64) string {
	return filepath.Join(directory, fmt.Sprintf("%016x.val", number))
}

// valueNumber returns the number of the value file that a name states.
func valueNumber(name string) (uint64, bool) {
	digits, isValues := strings.CutSuffix(name, ".val")
	number, err := strconv.ParseUint(digits, 16, 64)
	return number, isValues && err == nil && len(digits) == 16
}

func valueChecksum(number, offset uint64, rest []byte) uint32 {
	var place [16]byte
	binary.BigEndian.PutUint64(place[:], number)
	binary.BigEndian.PutUint64(place[8:], offset)
	return crc32.Update(crc32.Checksum(place[:], castagnoli), castagnoli, rest)
}

func uvarintBytes(value uint64) int { return len(binary.AppendUvarint(nil, value)) }

// recordBytes returns the size of the record of a key and of a value of length bytes.
func recordBytes(key string, length uint32) uint64 {
	return uint64(4 + uvarintBytes(uint64(len(key))) + uvarintBytes(uint64(length)) + len(key) + int(length))
}

// valueRecord returns the record of a key and value with its checksum left blank.
func valueRecord(key string, value []byte) []byte {
	record := binary.AppendUvarint(binary.AppendUvarint(make([]byte, 4, recordBytes(key, uint32(len(value)))), uint64(len(key))), uint64(len(value)))
	return append(append(record, key...), value...)
}

// readValue appends to destination the value of a key whose record starts at an offset of a value file.
func (pages *pager) readValue(destination []byte, key string, held item) ([]byte, error) {
	opened, err := pages.openValueFile(held.place.number)
	if err != nil {
		return destination, err
	}
	record := make([]byte, recordBytes(key, held.length))
	if _, err := opened.ReadAt(record, int64(held.place.offset)); err != nil && err != io.EOF {
		return destination, err
	}
	value := record[len(record)-int(held.length):]
	if binary.BigEndian.Uint32(record) != valueChecksum(held.place.number, held.place.offset, record[4:]) || string(record[len(record)-len(value)-len(key):len(record)-len(value)]) != key {
		return destination, errors.New("the value's record is damaged")
	}
	return append(destination, value...), nil
}

func (pages *pager) openValueFile(number uint64) (file, error) {
	pages.mutex.Lock()
	defer pages.mutex.Unlock()
	if opened, held := pages.openValueFiles[number]; held {
		return opened, nil
	}
	opened, err := pages.files.OpenFile(valuePath(pages.directory, number), os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	pages.openValueFiles[number] = opened
	return opened, nil
}

// valueFilesOf returns the value files that a root names.
func (pages *pager) valueFilesOf(root rootRecord) (valueFiles []valueFile, err error) {
	defer guard(&err)
	_, valueFiles, _ = pages.readMeta(root)
	return valueFiles, nil
}

func (pages *pager) close() error {
	pages.mutex.Lock()
	defer pages.mutex.Unlock()
	failed := []error{pages.file.Close()}
	for _, opened := range pages.openValueFiles {
		failed = append(failed, opened.Close())
	}
	return errors.Join(failed...)
}

// A valueWriter writes the value file of one checkpoint, which it creates for the first value.
type valueWriter struct {
	pages        *pager
	number, size uint64
	file         file
	buffered     *bufio.Writer
}

func (writer *valueWriter) add(key string, value []byte) *valuePlace {
	if writer.file == nil {
		writer.number = rand.Uint64()
		opened, err := writer.pages.files.OpenFile(valuePath(writer.pages.directory, writer.number), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
		check(err)
		writer.file, writer.buffered = opened, bufio.NewWriterSize(opened, 1<<20)
	}
	record, offset := valueRecord(key, value), writer.size
	binary.BigEndian.PutUint32(record, valueChecksum(writer.number, offset, record[4:]))
	_, err := writer.buffered.Write(record)
	check(err)
	writer.size += uint64(len(record))
	return &valuePlace{writer.number, offset}
}
