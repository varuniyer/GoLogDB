package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"GoLogDB/store"
)

func backupCommand(arguments []string) {
	flags := flag.NewFlagSet("backup", flag.ExitOnError)
	data := flags.String("data-directory", "", "The server keeps the store in this directory.")
	to := flags.String("to", "", "The backup goes into this existing empty directory.")
	flags.Parse(arguments)
	if *data == "" || *to == "" || flags.NArg() > 0 {
		flags.Usage()
		os.Exit(2)
	}
	summary, err := store.Backup(*data, *to)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(summary)
}

func verifyCommand(arguments []string) {
	if len(arguments) != 1 {
		fmt.Fprintln(os.Stderr, "Usage: gologdb verify DIRECTORY")
		os.Exit(2)
	}
	summary, err := store.Verify(arguments[0])
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(summary)
}
