// gladmin sets one project's credential through gologdb's administrative credential.
package main

import (
	"crypto/tls"
	"flag"
	"log"
	"os"

	"gologdb/benchmark/client"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "")
	ca := flag.String("ca", "", "")
	adminFile := flag.String("admin-password-file", "", "")
	name := flag.String("name", "ycsb", "")
	passwordFile := flag.String("password-file", "", "")
	flag.Parse()
	admin, err := os.ReadFile(*adminFile)
	if err != nil {
		log.Fatal(err)
	}
	password, err := os.ReadFile(*passwordFile)
	if err != nil {
		log.Fatal(err)
	}
	var cfg *tls.Config
	if *ca != "" {
		if cfg, err = client.TLSConfig(*ca); err != nil {
			log.Fatal(err)
		}
	}
	c, err := client.Dial(*addr, cfg, "admin", string(admin))
	if err != nil {
		log.Fatal(err)
	}
	if err := c.SetCredential(*name, string(password)); err != nil {
		log.Fatal(err)
	}
}
