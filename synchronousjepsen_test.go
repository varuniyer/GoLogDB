package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// A reply is the status of a put's answer, which is absent when the connection ended first.
type reply struct {
	status   byte
	received bool
}

// A refusingProxy forwards connections to a target. While refusing is set, it refuses new connections, and endAll ends the open ones.
type refusingProxy struct {
	listener net.Listener
	target   string
	refusing atomic.Bool
	mutex    sync.Mutex
	open     []net.Conn
}

func startProxy(t *testing.T, target string) *refusingProxy {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := &refusingProxy{listener: listener, target: target}
	t.Cleanup(func() { listener.Close(); proxy.endAll() })
	go func() {
		for {
			from, err := listener.Accept()
			if err != nil {
				return
			}
			to, err := net.Dial("tcp", target)
			if err != nil || proxy.refusing.Load() {
				from.Close()
				if to != nil {
					to.Close()
				}
				continue
			}
			proxy.mutex.Lock()
			proxy.open = append(proxy.open, from, to)
			proxy.mutex.Unlock()
			go func() { io.Copy(to, from); to.Close() }()
			go func() { io.Copy(from, to); from.Close() }()
		}
	}()
	return proxy
}

func (proxy *refusingProxy) endAll() {
	proxy.mutex.Lock()
	defer proxy.mutex.Unlock()
	for _, connection := range proxy.open {
		connection.Close()
	}
	proxy.open = nil
}

// TestSynchronousWritesSurviveAKilledPrimaryAndAStoppedReplica cuts and stops the replica of a primary that clients write to, kills the
// primary, and promotes the replica. It requires each key that answered OK on the promoted server and each key
// that answered Too Few Replicas absent from it.
func TestSynchronousWritesSurviveAKilledPrimaryAndAStoppedReplica(t *testing.T) {
	built := buildBinary(t)
	for seed := uint64(1); seed <= 3; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 11))
			directory := t.TempDir()
			writeFile := func(name, content string) string {
				path := filepath.Join(directory, name)
				if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
				return path
			}
			adminHash, err := hashPassword(adminPassword)
			if err != nil {
				t.Fatal(err)
			}
			replicationHash, err := hashPassword(replicationPassword)
			if err != nil {
				t.Fatal(err)
			}
			adminFile, replicationFile, passwordFile := writeFile("admin-hash", adminHash), writeFile("replication-hash", replicationHash), writeFile("password", replicationPassword+"\n")
			_, clientTLS := newCertificate(t, directory)
			certificate := filepath.Join(directory, "certificate.pem")
			primary, primaryAddress := runBinary(t, built, "-data-directory", filepath.Join(directory, "primary"), "-admin-password-hash", adminFile,
				"-certificate", certificate, "-key", filepath.Join(directory, "key.pem"), "-replication-password-hash", replicationFile,
				"-synchronous-replicas", "1", "-synchronous-timeout", "1s")
			proxy := startProxy(t, primaryAddress)
			replicaDirectory := filepath.Join(directory, "replica")
			replicaProcess, _ := runBinary(t, built, "-data-directory", replicaDirectory, "-admin-password-hash", adminFile, "-replica-of", proxy.listener.Addr().String(),
				"-replica-password-file", passwordFile, "-replica-certificate-authority-file", certificate, "-replica-synchronous")
			admin := login(t, primaryAddress, clientTLS, adminName, adminPassword)
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				if reply, err := admin.call(setCredentialRequest("one", "one password")); err == nil && reply[0] == statusOK {
					break
				} else if time.Now().After(deadline) {
					t.Fatalf("the primary answered %v, %v for twenty seconds", reply, err)
				}
			}
			const clients = 4
			outcomes := make([]map[string]reply, clients)
			var running sync.WaitGroup
			for i := range clients {
				client, outcome := login(t, primaryAddress, clientTLS, "one", "one password"), map[string]reply{}
				outcomes[i] = outcome
				running.Add(1)
				go func() {
					defer running.Done()
					for n := 0; ; n++ {
						key := fmt.Sprintf("client%d-write%d", i, n)
						outcome[key] = reply{}
						answer, err := client.call(putRequest(key, "value of "+key))
						if err != nil {
							return
						}
						outcome[key] = reply{status: answer[0], received: true}
					}
				}()
			}
			for range 2 + random.IntN(3) {
				time.Sleep(time.Duration(300+random.IntN(700)) * time.Millisecond)
				if random.IntN(2) == 0 {
					proxy.refusing.Store(true)
					proxy.endAll()
					time.Sleep(time.Duration(300+random.IntN(1500)) * time.Millisecond)
					proxy.refusing.Store(false)
				} else {
					syscall.Kill(replicaProcess.Process.Pid, syscall.SIGSTOP)
					time.Sleep(time.Duration(300+random.IntN(1500)) * time.Millisecond)
					syscall.Kill(replicaProcess.Process.Pid, syscall.SIGCONT)
				}
			}
			time.Sleep(time.Duration(random.IntN(1200)) * time.Millisecond)
			primary.Process.Kill()
			primary.Wait()
			running.Wait()
			replicaProcess.Process.Kill()
			replicaProcess.Wait()
			if printed, logged, status := run(t, built, "promote", "-data-directory", replicaDirectory, "-accept-loss"); status != 0 {
				t.Fatalf("promote printed %q and logged %q with status %d", printed, logged, status)
			}
			_, promoted := runBinary(t, built, "-data-directory", replicaDirectory, "-admin-password-hash", adminFile)
			reader := login(t, promoted, nil, "one", "one password")
			var acknowledged, refused, unconfirmed int
			for _, outcome := range outcomes {
				for key, outcomeOf := range outcome {
					_, _, found := reader.get(t, key)
					if !outcomeOf.received {
						unconfirmed++
						continue
					}
					switch outcomeOf.status {
					case statusOK:
						acknowledged++
						if !found {
							t.Errorf("%s answered OK and is missing from the promoted server", key)
						}
					case statusTooFewReplicas:
						refused++
						if found {
							t.Errorf("%s answered Too Few Replicas and is on the promoted server", key)
						}
					default:
						unconfirmed++
					}
				}
			}
			t.Logf("%d writes answered OK, %d answered Too Few Replicas, and %d ended unconfirmed or in a lost connection.", acknowledged, refused, unconfirmed)
			if acknowledged == 0 {
				t.Error("no write answered OK, so the run checked nothing")
			}
		})
	}
}
