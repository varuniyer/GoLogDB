// Command fetch-python unpacks the CPython of the constants below for this machine's architecture, from
// python-build-standalone, into the directory that its argument names, and leaves its interpreter at bin/python3.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
)

const version, release = "3.13.16", "20261020"

func fetchPython(directory string) error {
	// Each SHA-256 is that of the release's archive for one architecture.
	archives := map[string]struct{ machine, sha256 string }{
		"arm64": {"aarch64", "83621f7b2b1e5da63cae0b4c67612974547b14262676608e830e246cb832d07d"},
		"amd64": {"x86_64", "f326b7a386bf22def82e55dc3b95d2bef8b7c938b4c98ec32dd65433e7720b50"},
	}
	archive, ok := archives[runtime.GOARCH]
	if !ok {
		return errors.New("fetch-python has no SHA-256 for this machine's architecture, " + runtime.GOARCH)
	}
	if err := os.Mkdir(directory, 0o755); err != nil {
		return err
	}
	name := directory + "/python.tar.gz"
	file, err := os.Create(name)
	if err != nil {
		return err
	}
	defer file.Close()
	digest := sha256.New()
	response, err := http.Get("https://github.com/astral-sh/python-build-standalone/releases/download/" + release + "/cpython-" + version + "+" + release + "-" +
		archive.machine + "-unknown-linux-gnu-install_only_stripped.tar.gz")
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode >= 400 {
		return errors.New("The download of Python got " + response.Status)
	}
	if _, err := io.Copy(io.MultiWriter(file, digest), response.Body); err != nil {
		return err
	}
	if sum := hex.EncodeToString(digest.Sum(nil)); sum != archive.sha256 {
		return fmt.Errorf("%s has the SHA-256 %s", name, sum)
	}
	extraction := exec.Command("tar", "--extract", "--gzip", "--file", name, "--directory", directory, "--strip-components", "1")
	extraction.Stdout, extraction.Stderr = os.Stdout, os.Stderr
	if err := extraction.Run(); err != nil {
		return err
	}
	if err := os.Remove(name); err != nil {
		return err
	}
	printed, err := exec.Command(directory+"/bin/python3", "--version").Output()
	if err == nil && string(printed) != "Python "+version+"\n" {
		err = fmt.Errorf("the archive holds %q", printed)
	}
	return err
}

func main() {
	err := errors.New("usage: go run ./clients/python/fetch-python <directory>")
	if len(os.Args) == 2 {
		err = fetchPython(os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "fetch-python:", err)
		os.Exit(1)
	}
}
