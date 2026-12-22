package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"gologdb/store"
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
	flags := flag.NewFlagSet("verify", flag.ExitOnError)
	checkIndex := flags.Bool("index", false, "Also load the index file, replay the data log, and require the two states to be equal.")
	flags.Parse(arguments)
	if flags.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "Usage: gologdb verify [-index] DIRECTORY")
		os.Exit(2)
	}
	if !*checkIndex {
		summary, err := store.Verify(flags.Arg(0))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(summary)
		return
	}
	summary, indexSummary, err := store.VerifyIndex(flags.Arg(0))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(summary)
	fmt.Println(indexSummary)
}

// rebuildIndexCommand runs only while no server has the directory open.
func rebuildIndexCommand(arguments []string) {
	if len(arguments) != 1 {
		fmt.Fprintln(os.Stderr, "Usage: gologdb rebuild-index DIRECTORY")
		os.Exit(2)
	}
	if err := store.RebuildIndex(arguments[0]); err != nil {
		log.Fatal(err)
	}
}
