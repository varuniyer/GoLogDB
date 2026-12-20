// Command gologdb serves a store's keys and values over TCP. "gologdb hash" prints the hash of a
// password that it reads from standard input.
package main

import (
	"bufio"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"gologdb/store"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "hash" {
		password, _ := bufio.NewReader(os.Stdin).ReadString('\n')
		hash, err := hashPassword(strings.TrimRight(password, "\r\n"))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(hash)
		return
	}
	data := flag.String("data", "", "The server keeps the store in this directory.")
	listen := flag.String("listen", "127.0.0.1:7001", "The server listens on this address.")
	certificateFile := flag.String("certificate", "", "This file holds the TLS certificate chain in PEM.")
	keyFile := flag.String("key", "", "This file holds the certificate's private key in PEM.")
	adminHashFile := flag.String("admin-password-hash", "", "This file holds the line that \"gologdb hash\" printed for the administrative password.")
	adminNetworkList := flag.String("admin-networks", "127.0.0.0/8,::1/128", "The administrative credential logs in from these networks, which commas separate.")
	flag.Parse()
	if *data == "" || *adminHashFile == "" || (*certificateFile == "") != (*keyFile == "") {
		flag.Usage()
		os.Exit(2)
	}
	adminHash, err := os.ReadFile(*adminHashFile)
	if err != nil {
		log.Fatal(err)
	}
	admin, err := readPasswordHash(strings.TrimSpace(string(adminHash)))
	if err != nil {
		log.Fatal(err)
	}
	var adminNetworks []netip.Prefix
	for _, listed := range strings.Split(*adminNetworkList, ",") {
		network, err := netip.ParsePrefix(listed)
		if err != nil {
			log.Fatal(err)
		}
		adminNetworks = append(adminNetworks, network)
	}
	var listener net.Listener
	if *certificateFile != "" {
		certificate, err := tls.LoadX509KeyPair(*certificateFile, *keyFile)
		if err != nil {
			log.Fatal(err)
		}
		listener, err = tls.Listen("tcp", *listen, &tls.Config{Certificates: []tls.Certificate{certificate}})
		if err != nil {
			log.Fatal(err)
		}
	} else {
		// Without a certificate the server speaks plain TCP, which only a loopback address may carry.
		address, err := netip.ParseAddrPort(*listen)
		if err != nil || !address.Addr().IsLoopback() {
			log.Fatalf("Without -certificate and -key, -listen names a loopback address with a port, and it names %s.", *listen)
		}
		if listener, err = net.Listen("tcp", *listen); err != nil {
			log.Fatal(err)
		}
	}
	opened, err := store.Open(*data)
	if err != nil {
		log.Fatal(err)
	}
	s, err := newServer(opened, admin, adminNetworks)
	if err != nil {
		log.Fatal(err)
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
	log.Fatal(s.serve(listener))
}
