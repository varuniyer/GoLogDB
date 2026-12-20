// Command gologdb prints the hash of a password that "gologdb hash" reads from standard input.
package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strings"
)

func main() {
	if len(os.Args) != 2 || os.Args[1] != "hash" {
		log.Fatal("The one command is \"gologdb hash\".")
	}
	password, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	hash, err := hashPassword(strings.TrimRight(password, "\r\n"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(hash)
}
