package testhost

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const slotName = "mycelium-test-slot"

// Main bounds native test concurrency across worktrees. Each test binary
// holds one lane, so a long suite never keeps a short one waiting while any
// lane is free.
func Main(m *testing.M) int {
	if os.Getenv("CI") == "true" {
		return Run(m)
	}
	flag.Parse()
	threads := 1
	if filter := strings.Trim(flag.Lookup("test.run").Value.String(), "^$.*"); filter == "" || filter == "Test" {
		threads = max(1, min(wholePackageThreads, runtime.GOMAXPROCS(0)))
	}
	runtime.GOMAXPROCS(threads)
	parallel := false
	flag.Visit(func(f *flag.Flag) { parallel = parallel || f.Name == "test.parallel" })
	if !parallel {
		// The default was taken from the CPU count before this limit.
		if err := flag.Set("test.parallel", strconv.Itoa(threads)); err != nil {
			fmt.Fprintln(os.Stderr, "Mycelium test parallelism:", err)
			return 1
		}
	}
	lane, err := openSlot()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Mycelium test slot:", err)
		return 1
	}
	defer lane.Close()
	suiteSlot = lane
	return Run(m)
}

const wholePackageThreads = 3

func openSlot() (*os.File, error) {
	account, err := user.Current()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(account.HomeDir, "Library", "Caches")
	if account.HomeDir == "/var/empty" {
		// The gate clears Mycelium's variables and gives the job a private HOME.
		dir = os.Getenv(contract.EnvScratch)
		if dir == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, err
			}
			dir = filepath.Join(home, "Library", "Caches")
		}
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, slotName)
	if inherited := os.Getenv(slotFD); inherited != "" {
		return inheritedSlot(path, inherited)
	}
	return openLane(path)
}

func laneCount() int {
	// Every lane full of whole packages uses the host's CPUs once.
	return max(1, runtime.NumCPU()/wholePackageThreads)
}

func lanePath(path string, lane int) string {
	return path + "-" + strconv.Itoa(lane)
}

func openLane(path string) (*os.File, error) {
	count := laneCount()
	first := os.Getpid() % count
	for offset := range count {
		file, err := lockSlot(lanePath(path, (first+offset)%count), true)
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return file, err
		}
	}
	return lockSlot(lanePath(path, first), false)
}

func lockSlot(path string, nonblocking bool) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	if err := flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) && !nonblocking {
			fmt.Fprintln(os.Stderr, "Waiting for a Mycelium test lane")
			err = flock(fd, unix.LOCK_EX)
		}
		if err != nil {
			file.Close()
			return nil, err
		}
	}
	return file, nil
}

func inheritedSlot(path, descriptor string) (*os.File, error) {
	fd, err := strconv.Atoi(descriptor)
	if err != nil || fd < 3 {
		return nil, errors.New("invalid inherited test slot descriptor")
	}
	file := os.NewFile(uintptr(fd), path)
	for lane := range laneCount() {
		if sameSlot(file, lanePath(path, lane)) {
			if err := flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
				break
			}
			unix.CloseOnExec(fd)
			return file, nil
		}
	}
	file.Close()
	return nil, errors.New("inherited descriptor does not hold a test slot")
}

func sameSlot(file *os.File, path string) bool {
	info, err := file.Stat()
	expected, pathErr := os.Stat(path)
	return err == nil && pathErr == nil && os.SameFile(info, expected)
}
