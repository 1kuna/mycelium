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
)

const slotName = "mycelium-test-slot"

// Main bounds native test concurrency across worktrees.
func Main(m *testing.M) int {
	if os.Getenv("CI") == "true" {
		return m.Run()
	}
	flag.Parse()
	filter := strings.Trim(flag.Lookup("test.run").Value.String(), "^$.*")
	focused := filter != "" && filter != "Test"
	threads := 1
	if !focused {
		// A whole package holds every lane, so it gets a third of the host.
		threads = max(1, min(runtime.NumCPU()/3, runtime.GOMAXPROCS(0)))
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
	files, err := openSlots(focused)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Mycelium test slot:", err)
		return 1
	}
	defer closeSlots(files)
	suiteSlots = files
	return m.Run()
}

func openSlots(focused bool) ([]*os.File, error) {
	account, err := user.Current()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(account.HomeDir, "Library", "Caches")
	if slots := os.Getenv("GATE_DARWIN_SLOT_DIR"); slots != "" && account.HomeDir == "/var/empty" {
		dir = slots
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, slotName)
	if inherited := os.Getenv(slotFD); inherited != "" {
		return inheritedSlots(path, inherited)
	}
	var files []*os.File
	mode := unix.LOCK_EX
	if focused {
		lane, err := openLane(path)
		if err != nil {
			return nil, err
		}
		files = append(files, lane)
		mode = unix.LOCK_SH
	}
	// A waiting exclusive suite holds admission closed. Focused suites
	// wait for their lane before entering here, so they cannot delay it.
	admission, err := lockSlot(path+"-admit", unix.LOCK_EX, false)
	if err != nil {
		closeSlots(files)
		return nil, err
	}
	defer admission.Close()
	gate, err := lockSlot(path, mode, false)
	if err != nil {
		closeSlots(files)
		return nil, err
	}
	return append([]*os.File{gate}, files...), nil
}

func laneCount() int {
	// Reserve most CPU capacity for the host and keep SQLite I/O bounded
	// even on larger machines. Each suite gets one Go execution thread.
	return max(1, min(runtime.NumCPU()/6, 3))
}

func lanePath(path string, lane int) string {
	return path + "-" + strconv.Itoa(lane)
}

func openLane(path string) (*os.File, error) {
	count := laneCount()
	first := os.Getpid() % count
	for offset := range count {
		file, err := lockSlot(lanePath(path, (first+offset)%count), unix.LOCK_EX, true)
		if !errors.Is(err, unix.EWOULDBLOCK) {
			return file, err
		}
	}
	return lockSlot(lanePath(path, first), unix.LOCK_EX, false)
}

func lockSlot(path string, mode int, nonblocking bool) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	if err := flock(fd, mode|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) && !nonblocking {
			fmt.Fprintln(os.Stderr, "Waiting for another Mycelium test suite")
			err = flock(fd, mode)
		}
		if err != nil {
			file.Close()
			return nil, err
		}
	}
	return file, nil
}

func flock(fd, mode int) error {
	for {
		err := unix.Flock(fd, mode)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func inheritedSlots(path, value string) ([]*os.File, error) {
	descriptors := strings.Split(value, ",")
	if len(descriptors) > 2 {
		return nil, errors.New("invalid inherited test slots")
	}
	var files []*os.File
	for i, descriptor := range descriptors {
		fd, err := strconv.Atoi(descriptor)
		if err != nil || fd < 3 {
			closeSlots(files)
			return nil, errors.New("invalid inherited test slot descriptor")
		}
		file := os.NewFile(uintptr(fd), path)
		files = append(files, file)
		valid := sameSlot(file, path)
		if i == 1 {
			valid = false
			for lane := range laneCount() {
				if sameSlot(file, lanePath(path, lane)) {
					valid = true
					break
				}
			}
		}
		if !valid {
			closeSlots(files)
			return nil, errors.New("inherited descriptor does not name a test slot")
		}
		mode := unix.LOCK_EX
		if i == 0 && len(descriptors) == 2 {
			mode = unix.LOCK_SH
		}
		if err := flock(fd, mode|unix.LOCK_NB); err != nil {
			closeSlots(files)
			return nil, err
		}
		unix.CloseOnExec(fd)
	}
	return files, nil
}

func sameSlot(file *os.File, path string) bool {
	info, err := file.Stat()
	expected, pathErr := os.Stat(path)
	return err == nil && pathErr == nil && os.SameFile(info, expected)
}

func closeSlots(files []*os.File) {
	for _, file := range files {
		file.Close()
	}
}
