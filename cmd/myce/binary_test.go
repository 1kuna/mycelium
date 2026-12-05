package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

var devBinary struct {
	sync.Once
	path string
	err  error
	out  []byte
}

// All dev journeys use the same race-instrumented CLI. Its executable belongs
// to the suite.
func devTestBinary(t *testing.T) string {
	t.Helper()
	devBinary.Do(func() {
		devBinary.path = filepath.Join(os.Getenv("MYCE_TEST_ROOT"), "myce-dev-test")
		if binary := os.Getenv("GATE_TEST_CLI_BINARY"); binary != "" {
			// Reuse the compiled bytes, with the same path and independent inode
			// as an ordinary go test.
			devBinary.err = copyTestBinary(binary, devBinary.path)
			if devBinary.err == nil {
				devBinary.err = os.Chmod(devBinary.path, 0700)
			}
			return
		}
		devBinary.out, devBinary.err = exec.Command("go", "build", "-p", "1", "-tags=myce_test", "-race", "-o", devBinary.path, ".").CombinedOutput()
	})
	if devBinary.err != nil {
		t.Fatalf("prepare dev CLI: %v\n%s", devBinary.err, devBinary.out)
	}
	return devBinary.path
}

func copyTestBinary(src, dest string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Sync(), out.Close())
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
