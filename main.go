// Command gologdb serves a store's keys and values over TCP or a Unix socket, or with -replica-of serves a copy of another server's
// store. Its commands are "hash", which prints a password's hash, "backup", "verify", and "promote",
// which makes a replica's directory a primary's.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"GoLogDB/store"
)

func hashCommand() {
	// A signal waits in its channel until the terminal has its settings again.
	signals, stops := make(chan os.Signal, 1), make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	signal.Notify(stops, syscall.SIGTSTP)
	var lines chan string
	var password string
	var received os.Signal
	var errno syscall.Errno
	for stopped := true; stopped; {
		// The settings are read after each stop, because a shell can change them while the command is stopped.
		var settings syscall.Termios
		if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, os.Stdin.Fd(), syscall.TCGETS, uintptr(unsafe.Pointer(&settings))); errno != 0 {
			log.Fatal("Standard input must be a terminal, because \"gologdb hash\" reads the password there with the echo off.")
		}
		withoutEcho := settings
		withoutEcho.Lflag &^= syscall.ECHO
		if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, os.Stdin.Fd(), syscall.TCSETS, uintptr(unsafe.Pointer(&withoutEcho))); errno != 0 {
			log.Fatal(errno)
		}
		fmt.Fprint(os.Stderr, "Password: ")
		if lines == nil {
			lines = make(chan string, 1)
			go func() {
				line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
				lines <- line
			}()
		}
		stopped = false
		select {
		case password = <-lines:
		case received = <-signals:
		case <-stops:
			stopped = true
		}
		_, _, errno = syscall.Syscall(syscall.SYS_IOCTL, os.Stdin.Fd(), syscall.TCSETS, uintptr(unsafe.Pointer(&settings)))
		if stopped {
			// os/signal keeps its handler for SIGTSTP once Notify names it, so the kernel gets the default action
			// for this stop alone. It delivers a signal that a thread sends to itself before the call returns.
			var defaultAction, notifyingAction [4]uintptr
			runtime.LockOSThread()
			syscall.Syscall6(syscall.SYS_RT_SIGACTION, uintptr(syscall.SIGTSTP), uintptr(unsafe.Pointer(&defaultAction)), uintptr(unsafe.Pointer(&notifyingAction)), 8, 0, 0)
			syscall.Tgkill(syscall.Getpid(), syscall.Gettid(), syscall.SIGTSTP)
			syscall.Syscall6(syscall.SYS_RT_SIGACTION, uintptr(syscall.SIGTSTP), uintptr(unsafe.Pointer(&notifyingAction)), 0, 8, 0, 0)
			runtime.UnlockOSThread()
		}
	}
	// The typed line end stays hidden while the echo is off, so standard error gets one here.
	fmt.Fprintln(os.Stderr)
	if received != nil {
		log.Fatalf("The signal %q ended \"gologdb hash\" before it read a password.", received)
	}
	if errno != 0 {
		log.Fatal(errno)
	}
	signal.Stop(signals)
	hash, err := hashPassword(strings.TrimRight(password, "\r\n"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(hash)
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "hash" {
		hashCommand()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "backup" {
		backupCommand(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		verifyCommand(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "promote" {
		promoteCommand(os.Args[2:])
		return
	}
	data := flag.String("data-directory", "", "The server keeps the store in this directory.")
	listen := flag.String("listen", "127.0.0.1:7001", "The server listens on this address, or with fd/N on the listening socket that its parent passed as descriptor N.")
	certificateFile := flag.String("certificate", "", "This file holds the TLS certificate chain in PEM.")
	keyFile := flag.String("key", "", "This file holds the certificate's private key in PEM.")
	adminHashFile := flag.String("admin-password-hash", "", "This file holds the line that \"gologdb hash\" printed for the administrative password.")
	adminNetworkList := flag.String("admin-networks", "127.0.0.0/8,::1/128", "The administrative credential logs in from these networks, which commas separate.")
	replicationHashFile := flag.String("replication-password-hash", "", "This file holds the line that \"gologdb hash\" printed for the password of the replication credential, which replicas log in with.")
	replicationNetworkList := flag.String("replication-networks", "127.0.0.0/8,::1/128", "The replication credential logs in from these networks, which commas separate.")
	replicaOf := flag.String("replica-of", "", "The server replicates from the primary at this host and port, and answers every write with the status Replica.")
	replicaName := flag.String("replica-name", replicationName, "The replica logs in to the primary with this credential name.")
	replicaPasswordFile := flag.String("replica-password-file", "", "This file holds the replica's password in its first line, and its mode grants access to its owner alone.")
	replicaCertificateAuthorityFile := flag.String("replica-certificate-authority-file", "", "This file holds the certificates in PEM that the replica trusts for the primary, in place of the system's.")
	synchronousReplicas := flag.Int("synchronous-replicas", 0, "The primary answers a write only after this many replicas hold it, at least 1, and it answers the status Too Few Replicas while fewer are up to date.")
	synchronousTimeout := flag.Duration("synchronous-timeout", defaultSynchronousTimeout, "The primary answers the status Unconfirmed to a committed write when fewer than the required replicas confirm it within this time.")
	replicaSynchronous := flag.Bool("replica-synchronous", false, "The replica tells the primary which sequence number it has synced, so the primary counts it for the writes that wait for replicas.")
	compressMinimum := flag.Int("compress-minimum-bytes", 256, "The server compresses each value of at least this many bytes when it commits it.")
	compressionLevel := flag.Int("compression-level", 5, "The server compresses values with deflate at this level, from 1 to 9.")
	cacheBytes := flag.Int("cache-bytes", store.DefaultOptions.CacheBytes, "The server keeps at most about this many bytes of the tree's decoded nodes in memory.")
	checkpointBytes := flag.Int("checkpoint-bytes", store.DefaultOptions.CheckpointBytes, "A checkpoint is due once the changes in memory or the log's segment reach this many bytes, at least 1.")
	logRetainBytes := flag.Int64("log-retain-bytes", store.DefaultOptions.LogRetainBytes, "The server retains this many bytes of the log before its checkpoint for replicas.")
	requestSemaphoreBytes := flag.Int("request-semaphore-bytes", semaphoreBytes, fmt.Sprintf("The request frames over %d bytes hold at most this many bytes together, at least %d.", largeBytes, maxRequestBytes))
	replySemaphoreBytes := flag.Int("reply-semaphore-bytes", semaphoreBytes, fmt.Sprintf("The scans, range scans, and multi-gets take %d bytes each of this many, at least %d.", maxReplyBytes, maxReplyBytes))
	flag.Parse()
	replicating := *replicaOf != ""
	waiting, timeoutSet := false, false
	flag.Visit(func(set *flag.Flag) {
		waiting, timeoutSet = waiting || set.Name == "synchronous-replicas", timeoutSet || set.Name == "synchronous-timeout"
	})
	if *data == "" || *adminHashFile == "" || (*certificateFile == "") != (*keyFile == "") || replicating != (*replicaPasswordFile != "") ||
		!replicating && (*replicaCertificateAuthorityFile != "" || *replicaName != replicationName || *replicaSynchronous) || replicating && *replicationHashFile != "" ||
		*cacheBytes < 0 || *requestSemaphoreBytes < maxRequestBytes || *replySemaphoreBytes < maxReplyBytes || *checkpointBytes < 1 || *logRetainBytes < 0 || waiting && *synchronousReplicas < 1 || waiting && (replicating || *replicationHashFile == "") || timeoutSet && (!waiting || *synchronousTimeout <= 0) {
		flag.Usage()
		os.Exit(2)
	}
	networksOf := func(list string) []netip.Prefix {
		var networks []netip.Prefix
		for _, listed := range strings.Split(list, ",") {
			network, err := netip.ParsePrefix(listed)
			if err != nil {
				log.Fatal(err)
			}
			networks = append(networks, network)
		}
		return networks
	}
	adminHash, err := os.ReadFile(*adminHashFile)
	if err != nil {
		log.Fatal(err)
	}
	admin, err := readPasswordHash(strings.TrimSpace(string(adminHash)))
	if err != nil {
		log.Fatal(err)
	}
	adminNetworks := networksOf(*adminNetworkList)
	var configuration *tls.Config
	if *certificateFile != "" {
		certificate, err := tls.LoadX509KeyPair(*certificateFile, *keyFile)
		if err != nil {
			log.Fatal(err)
		}
		configuration = &tls.Config{Certificates: []tls.Certificate{certificate}}
	}
	// Without a certificate the server speaks plain text, which only a Unix socket or a loopback address may carry.
	const plainRefusal = "Without -certificate and -key, -listen names a loopback address with a port, or fd/N of a Unix socket or a loopback socket, and it names %s."
	var listener net.Listener
	if number, inherited := strings.CutPrefix(*listen, "fd/"); inherited {
		descriptor, err := strconv.ParseUint(number, 10, 31)
		if err != nil {
			log.Fatalf("-listen fd/N takes a descriptor's number as N, and it names %s.", *listen)
		}
		file := os.NewFile(uintptr(descriptor), *listen)
		if listener, err = net.FileListener(file); err != nil {
			log.Fatal(err)
		}
		// The listener holds a duplicate of the descriptor.
		file.Close()
		switch address := listener.Addr().(type) {
		case *net.TCPAddr:
			if configuration == nil && !address.AddrPort().Addr().Unmap().IsLoopback() {
				log.Fatalf(plainRefusal, *listen)
			}
		case *net.UnixAddr:
			if address.Net != "unix" {
				log.Fatalf("-listen fd/N takes a stream socket, and %s is a %s socket.", *listen, address.Net)
			}
		default:
			log.Fatalf("-listen fd/N takes a TCP or Unix stream socket, and %s is a %s socket.", *listen, address.Network())
		}
	} else {
		if configuration == nil {
			address, err := netip.ParseAddrPort(*listen)
			if err != nil || !address.Addr().IsLoopback() {
				log.Fatalf(plainRefusal, *listen)
			}
		}
		if listener, err = net.Listen("tcp", *listen); err != nil {
			log.Fatal(err)
		}
	}
	if configuration != nil {
		listener = tls.NewListener(listener, configuration)
	}
	var password string
	if replicating {
		if password, err = readPasswordFile(*replicaPasswordFile); err != nil {
			log.Fatal(err)
		}
	}
	if err := checkDirectoryRole(*data, replicating); err != nil {
		log.Fatal(err)
	}
	opened, err := store.Open(*data, store.Options{CacheBytes: *cacheBytes, CheckpointBytes: *checkpointBytes, LogRetainBytes: *logRetainBytes})
	if err != nil {
		log.Fatal(err)
	}
	if err := opened.SetCompression(*compressMinimum, *compressionLevel); err != nil {
		log.Fatal(err)
	}
	server, err := newServer(opened, admin, adminNetworks)
	if err != nil {
		log.Fatal(err)
	}
	server.requestSemaphore, server.replySemaphore = newByteSemaphore(*requestSemaphoreBytes), newByteSemaphore(*replySemaphoreBytes)
	if *replicationHashFile != "" {
		replicationHash, err := os.ReadFile(*replicationHashFile)
		if err != nil {
			log.Fatal(err)
		}
		replication, err := readPasswordHash(strings.TrimSpace(string(replicationHash)))
		if err != nil {
			log.Fatal(err)
		}
		if err := server.admitReplication(replication, networksOf(*replicationNetworkList)); err != nil {
			log.Fatal(err)
		}
	}
	if waiting {
		server.limits.synchronousTimeout = *synchronousTimeout
		server.waitForReplicas(*synchronousReplicas)
		go server.logReplicas()
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-stop
		// Close waits for a commit in progress, and every later commit fails.
		if err := opened.Close(); err != nil {
			log.Fatal(err)
		}
		os.Exit(0)
	}()
	log.Printf("gologdb serves %s on %s.", *data, listener.Addr())
	if replicating {
		server.replica = true
		replica, err := newReplica(server, opened, *replicaOf, *replicaName, password, *replicaCertificateAuthorityFile)
		if err != nil {
			log.Fatal(err)
		}
		if *replicaSynchronous {
			replica.synchronous, replica.directory = true, *data
			if replica.identity, err = loadIdentity(*data); err != nil {
				log.Fatal(err)
			}
			if replica.reported, replica.recorded, err = readSynchronousState(*data); err != nil {
				log.Fatal(err)
			}
		}
		go func() { log.Fatal(replica.run(context.Background())) }()
	}
	log.Fatal(server.serve(listener))
}
