package testhost

import (
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

// Main gives local macOS suites one shared slot and one Go execution thread.
// CI runners are dedicated to their jobs and keep their normal parallelism.
func Main(m *testing.M) int {
	// The release gate owns the same slot across all its test invocations.
	if os.Getenv("GATE_DARWIN_TEST_SLOT") == "held" || os.Getenv("CI") == "true" {
		return m.Run()
	}
	runtime.GOMAXPROCS(1)
	file, err := openSlot()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Mycelium test slot:", err)
		return 1
	}
	defer file.Close()
	suiteSlot = file
	return m.Run()
}

func openSlot() (*os.File, error) {
	account, err := user.Current()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(account.HomeDir, "Library", "Caches")
	path := filepath.Join(dir, "mycelium-test-slot")
	if inherited := os.Getenv(slotFD); inherited != "" {
		fd, err := strconv.Atoi(inherited)
		if err != nil || fd < 3 {
			return nil, errors.New("invalid inherited test slot")
		}
		file := os.NewFile(uintptr(fd), path)
		info, err := file.Stat()
		expected, pathErr := os.Stat(path)
		if err != nil || pathErr != nil || !os.SameFile(info, expected) {
			file.Close()
			return nil, errors.New("inherited descriptor does not name the test slot")
		}
		if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
			file.Close()
			return nil, err
		}
		unix.CloseOnExec(fd)
		return file, nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EINTR) {
		fmt.Fprintln(os.Stderr, "Waiting for another Mycelium test suite")
		for {
			err = unix.Flock(fd, unix.LOCK_EX)
			if !errors.Is(err, unix.EINTR) {
				break
			}
		}
	}
	if err != nil {
		unix.Close(fd)
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}
