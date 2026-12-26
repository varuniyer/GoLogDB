// create-project-credential sets one project's credential through gologdb's administrative credential.
package main

import (
	"crypto/tls"
	"flag"
	"log"
	"os"

	"GoLogDB/client"
)

func main() {
	address := flag.String("address", "127.0.0.1:7001", "")
	certificateAuthorityFile := flag.String("certificate-authority-file", "", "")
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
	var tlsConfiguration *tls.Config
	if *certificateAuthorityFile != "" {
		if tlsConfiguration, err = client.TLSConfiguration(*certificateAuthorityFile); err != nil {
			log.Fatal(err)
		}
	}
	connection, err := client.Dialer{TLS: tlsConfiguration}.Dial(*address, "admin", string(admin))
	if err != nil {
		log.Fatal(err)
	}
	if err := connection.SetCredential(*name, string(password)); err != nil {
		log.Fatal(err)
	}
}
