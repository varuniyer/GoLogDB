package main

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

// TestRepliesMatchAModelAcrossValueSizes sends batches of mixed requests in one segment each to one
// connection, with values from empty to over the size of a reused reply buffer and keys that grow a
// reused frame buffer, and requires each reply to equal the bytes that a model of the store gives.
func TestRepliesMatchAModelAcrossValueSizes(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	random := rand.New(rand.NewPCG(5, 5))
	type held struct {
		value   string
		version uint64
	}
	model := map[string]held{}
	sequence := client.must(t, statusOK, putRequest("warm", "up")).uint64()
	sizes := []int{0, 1, 100, 5000, 70000, 600000}
	for batch := 0; batch < 60; batch++ {
		var expected [][]byte
		for range 1 + random.IntN(8) {
			key := fmt.Sprintf("k%d", random.IntN(10))
			switch random.IntN(5) {
			case 0:
				value := strings.Repeat(string(rune('a'+random.IntN(26))), sizes[random.IntN(len(sizes))])
				// Each put is a commit of its own here, so its version follows the last one's.
				sequence++
				model[key] = held{value, sequence}
				expected = append(expected, binary.BigEndian.AppendUint64([]byte{statusOK}, sequence))
				if err := client.send(putRequest(key, value)); err != nil {
					t.Fatal(err)
				}
			case 1:
				at, found := model[key]
				answer := []byte{statusOK, asByte(found)}
				if found {
					answer = appendBytes(append(binary.BigEndian.AppendUint64(answer, at.version), 1), []byte(at.value))
				}
				expected = append(expected, answer)
				if err := client.send(getRequest(key)); err != nil {
					t.Fatal(err)
				}
			case 2:
				at, found := model[key]
				answer := []byte{statusOK, asByte(found)}
				if found {
					answer = append(binary.BigEndian.AppendUint64(answer, at.version), 0)
				}
				expected = append(expected, answer)
				if err := client.send(binary.BigEndian.AppendUint64(append(appendBytes([]byte{operationGet}, []byte(key)), 0), at.version)); err != nil {
					t.Fatal(err)
				}
			case 3:
				keys := [][]byte{[]byte(key), []byte(strings.Repeat("m", 1+random.IntN(3000))), []byte(fmt.Sprintf("k%d", random.IntN(10)))}
				answer := []byte{statusOK, 0}
				answer = binary.BigEndian.AppendUint32(answer, uint32(len(keys)))
				for _, asked := range keys {
					if at, found := model[string(asked)]; found {
						answer = appendBytes(binary.BigEndian.AppendUint64(append(answer, 1), at.version), []byte(at.value))
					} else {
						answer = append(answer, 0)
					}
				}
				expected = append(expected, answer)
				if err := client.send(encodeRequest(request{operation: operationMultiGet, keys: keys})); err != nil {
					t.Fatal(err)
				}
			case 4:
				limit := uint32(1 + random.IntN(6))
				var listed []byte
				count, total := uint32(0), 0
				for i := range 10 {
					name := fmt.Sprintf("k%d", i)
					if at, found := model[name]; found {
						total++
						if count < limit {
							listed = appendBytes(binary.BigEndian.AppendUint64(appendBytes(listed, []byte(name)), at.version), []byte(at.value))
							count++
						}
					}
				}
				answer := binary.BigEndian.AppendUint32([]byte{statusOK, asByte(total > int(limit))}, count)
				expected = append(expected, append(answer, listed...))
				if err := client.send(scanRequest("k", 0, "", limit)); err != nil {
					t.Fatal(err)
				}
			}
		}
		for i, want := range expected {
			reply, err := client.receive()
			if err != nil {
				t.Fatal(err)
			}
			if string(reply) != string(want) {
				t.Fatalf("batch %d reply %d has %d bytes, and the model's reply has %d", batch, i, len(reply), len(want))
			}
		}
	}
}
