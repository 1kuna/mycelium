package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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
// to the suite so observer teardown can prove custody before removing HOME.
func devTestBinary(t *testing.T) string {
	t.Helper()
	devBinary.Do(func() {
		devBinary.path = filepath.Join(os.Getenv("MYCE_TEST_ROOT"), "myce-dev-test")
		if binary := os.Getenv("GATE_TEST_CLI_BINARY"); binary != "" {
			// Reuse the compiled bytes, with the same path and independent inode
			// as an ordinary go test. A gate-owned image outside this suite is
			// deliberately excluded by stopCLIObserverFixtures.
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

// Darwin linking spends time compressing DWARF that versioned CLI fixtures do
// not read. Keep Linux's measured build path and Go runtime symbols unchanged.
func versionedFixtureLDFlags(version string) string {
	flags := "-X mycelium/internal/myce.BuildVersion=" + version
	if runtime.GOOS == "darwin" {
		flags = "-w " + flags
	}
	return flags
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
