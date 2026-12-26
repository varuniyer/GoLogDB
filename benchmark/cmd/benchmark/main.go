// benchmark starts the instances of a benchmark run and runs each plan on them.
// Its actions are ec2, prepare-instance, server, run-plan, readbuffers, and loopback.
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

func command(name string, arguments ...string) *exec.Cmd {
	prepared := exec.Command(name, arguments...)
	prepared.Stdout, prepared.Stderr = os.Stdout, os.Stderr
	return prepared
}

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

// reportedOutput returns what output returns and reports a failure on standard error.
func reportedOutput(name string, arguments ...string) string {
	text, err := output(name, arguments...)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	return text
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
		"ec2": manageInstances, "prepare-instance": prepareInstance, "server": serverAction, "run-plan": runPlan, "readbuffers": readBuffers, "loopback": loopback,
	}
	if len(os.Args) < 2 || actions[os.Args[1]] == nil {
		fail("Run it as benchmark ACTION ARGUMENTS..., where ACTION is ec2, prepare-instance, server, run-plan, readbuffers, or loopback.")
	}
	actions[os.Args[1]](os.Args[2:])
}
