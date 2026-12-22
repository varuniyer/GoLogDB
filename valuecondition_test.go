package main

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"gologdb/store"
)

// valueIs returns a condition that holds while the key holds the value.
func valueIs(key, value string) condition {
	return condition{key: []byte(key), onValue: true, value: []byte(value)}
}

func putEffect(key, value string) []effect {
	return []effect{{operation: effectPut, key: []byte(key), value: []byte(value)}}
}

func deleteEffect(key string) []effect { return []effect{{operation: effectDelete, key: []byte(key)}} }

func TestValueConditionsOverTheWire(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("k", "abc"))
	client.must(t, statusOK, putRequest("empty", ""))
	client.must(t, statusRefused, transactionRequest([]condition{valueIs("k", "abd")}, putEffect("k", "next")))
	client.must(t, statusRefused, transactionRequest([]condition{valueIs("k", "ab")}, putEffect("k", "next")))
	client.must(t, statusRefused, transactionRequest([]condition{valueIs("absent", "")}, putEffect("k", "next")))
	client.must(t, statusOK, transactionRequest([]condition{valueIs("empty", "")}, nil))
	client.must(t, statusRefused, transactionRequest([]condition{valueIs("empty", "x")}, nil))
	client.must(t, statusOK, transactionRequest([]condition{valueIs("k", "abc")}, putEffect("k", "next")))
	if value, _, _ := client.get(t, "k"); value != "next" {
		t.Fatalf("k holds %q", value)
	}
	client.must(t, statusRefused, transactionRequest([]condition{valueIs("k", "abc")}, deleteEffect("k")))
	client.must(t, statusOK, transactionRequest([]condition{valueIs("k", "next")}, deleteEffect("k")))
	if _, _, found := client.get(t, "k"); found {
		t.Fatal("a delete under a value condition left the key")
	}
	// A refused value condition leaves every effect out, and two conditions both have to hold.
	client.must(t, statusOK, putRequest("a", "1"))
	client.must(t, statusOK, putRequest("b", "2"))
	client.must(t, statusRefused, transactionRequest([]condition{valueIs("a", "1"), valueIs("b", "3")}, putEffect("a", "changed")))
	if value, _, _ := client.get(t, "a"); value != "1" {
		t.Fatalf("a refused transaction left a as %q", value)
	}
	client.must(t, statusOK, transactionRequest([]condition{valueIs("a", "1"), valueIs("b", "2")}, putEffect("a", "changed")))
}

func TestAValueConditionSeesTheWritesOfItsOwnCommit(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	for _, body := range [][]byte{
		putRequest("seq", "1"),
		transactionRequest([]condition{valueIs("seq", "1")}, putEffect("seq", "2")),
		transactionRequest([]condition{valueIs("seq", "1")}, putEffect("seq", "3")),
		transactionRequest([]condition{valueIs("seq", "2")}, deleteEffect("seq")),
		transactionRequest([]condition{valueIs("seq", "")}, nil),
	} {
		client.send(body)
	}
	for i, status := range []byte{statusOK, statusOK, statusRefused, statusOK, statusRefused} {
		if reply, err := client.receive(); err != nil || reply[0] != status {
			t.Fatalf("pipelined write %d answers %v, %v", i, reply, err)
		}
	}
}

func TestALeaseReleasesItselfByValue(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	held := string(binary.BigEndian.AppendUint64(nil, client.must(t, statusOK, leaseRequest("lock", "me", 60_000)).uint64()))
	client.must(t, statusRefused, transactionRequest([]condition{valueIs("lock", held+"you")}, deleteEffect("lock")))
	client.must(t, statusOK, transactionRequest([]condition{valueIs("lock", held+"me")}, deleteEffect("lock")))
}

func TestValueConditionsStayInsideTheProject(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	project, prefixProject := newProject(t, address, nil, "a"), newProject(t, address, nil, "ab")
	project.must(t, statusOK, putRequest("k", "A"))
	prefixProject.must(t, statusOK, putRequest("k", "AB"))
	project.must(t, statusRefused, transactionRequest([]condition{valueIs("k", "AB")}, nil))
	project.must(t, statusOK, transactionRequest([]condition{valueIs("k", "A")}, nil))
	prefixProject.must(t, statusOK, transactionRequest([]condition{valueIs("k", "AB")}, deleteEffect("k")))
	if value, _, _ := project.get(t, "k"); value != "A" {
		t.Fatalf("a holds %q", value)
	}
	login(t, address, nil, adminName, adminPassword).must(t, statusForbidden, transactionRequest([]condition{valueIs("k", "A")}, nil))
}

// TestValueConditionsMatchAMap compares a sequential client with a map over random writes that name the key's value.
func TestValueConditionsMatchAMap(t *testing.T) {
	_, address := startServer(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	random := rand.New(rand.NewPCG(1, 2))
	model := map[string]string{}
	for step := range 1500 {
		key := fmt.Sprintf("k%d", random.IntN(6))
		held, found := model[key]
		want := held
		if random.IntN(2) == 0 {
			want = strings.Repeat(string(rune('a'+random.IntN(3))), random.IntN(4))
		}
		holds := found && want == held
		effects := putEffect(key, "z")
		if random.IntN(2) == 0 {
			effects = deleteEffect(key)
		}
		status := byte(statusRefused)
		if holds {
			status = statusOK
		}
		client.must(t, status, transactionRequest([]condition{valueIs(key, want)}, effects))
		if holds && effects[0].operation == effectDelete {
			delete(model, key)
		} else if holds {
			model[key] = "z"
		}
		if random.IntN(3) == 0 {
			value := strings.Repeat(string(rune('a'+random.IntN(3))), random.IntN(4))
			client.must(t, statusOK, putRequest(key, value))
			model[key] = value
		}
		got, _, present := client.get(t, key)
		if modeled, ok := model[key]; present != ok || got != modeled {
			t.Fatalf("step %d: %s holds %q (%v), the model holds %q (%v)", step, key, got, present, modeled, ok)
		}
	}
}

// TestAPromotedFollowerRefusesAVersionThatNamesAnotherValue promotes a follower that is behind its primary. The
// follower then gives the sequence number of a commit that it lacks to another write, so a version condition holds
// for a different value than the client read, and a value condition refuses it.
func TestAPromotedFollowerRefusesAVersionThatNamesAnotherValue(t *testing.T) {
	_, address := startPrimary(t, nil, keepLimits)
	client := newProject(t, address, nil, "one")
	client.must(t, statusOK, putRequest("k", "first"))
	running := startFollower(t, t.TempDir(), address, "")
	running.waitFor(t, 1)
	running.stop()
	running.store.Close()
	client.must(t, statusOK, putRequest("k", "read"))
	_, readVersion, _ := client.get(t, "k")
	opened, err := store.Open(running.directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { opened.Close() })
	_, promoted := serveStore(t, opened, nil, keepLimits)
	promotedClient := login(t, promoted, nil, "one", "one password")
	promotedClient.must(t, statusOK, putRequest("k", "other"))
	if _, held, _ := promotedClient.get(t, "k"); held != readVersion {
		t.Fatalf("the promoted server holds k at version %d, and the test needs %d", held, readVersion)
	}
	promotedClient.must(t, statusRefused, transactionRequest([]condition{valueIs("k", "read")}, putEffect("k", "mine")))
	promotedClient.must(t, statusOK, transactionRequest([]condition{{key: []byte("k"), version: readVersion}}, putEffect("k", "mine")))
}
