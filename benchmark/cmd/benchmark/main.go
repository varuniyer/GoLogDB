// benchmark runs a server instance's named actions and the rounds of the read-buffers measurements.
// Its actions are server and readbuffers.
package main

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
)

func environment(name, unset string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return unset
}

// command returns a command that writes to this process's standard output and standard error.
func command(name string, arguments ...string) *exec.Cmd {
	prepared := exec.Command(name, arguments...)
	prepared.Stdout, prepared.Stderr = os.Stdout, os.Stderr
	return prepared
}

// named adds a command's arguments to the error that running it returned.
func named(prepared *exec.Cmd, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", strings.Join(prepared.Args, " "), err)
	}
	return nil
}

func run(name string, arguments ...string) error {
	prepared := command(name, arguments...)
	return named(prepared, prepared.Run())
}

// output returns a command's standard output without its final newlines.
func output(name string, arguments ...string) (string, error) {
	prepared := exec.Command(name, arguments...)
	prepared.Stderr = os.Stderr
	text, err := prepared.Output()
	return strings.TrimRight(string(text), "\n"), named(prepared, err)
}

func requireArguments(arguments []string, count int) {
	if len(arguments) < count {
		fmt.Fprintf(os.Stderr, "The argument count is %d, and this action needs at least %d.\n", len(arguments), count)
		os.Exit(1)
	}
}

// at returns the field at index, or an empty string when the fields end before it.
func at(fields []string, index int) string {
	if index < len(fields) {
		return fields[index]
	}
	return ""
}

func fail(message any) {
	fmt.Fprintln(os.Stderr, message)
	os.Exit(1)
}

func main() {
	actions := map[string]func([]string){
		"server": serverAction, "readbuffers": readBuffers,
	}
	if len(os.Args) < 2 || actions[os.Args[1]] == nil {
		fail("Run it as benchmark ACTION ARGUMENTS..., where ACTION is server or readbuffers.")
	}
	actions[os.Args[1]](os.Args[2:])
}
