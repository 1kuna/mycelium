package carry

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

func ready() string { return "" }

func totalMemory() int64 { n, _ := unix.SysctlUint64("hw.memsize"); return int64(n) }

func start(g guestConfig, console io.Writer) (*exec.Cmd, error) {
	c := exec.Command(filepath.Join(Kit(), Tool), g.kernel, g.initrd, g.disk, g.sock, strconv.FormatInt(g.memory, 10), strconv.Itoa(g.cpus), g.cmdline("hvc0"))
	c.Stdout, c.Stderr = console, console
	in, err := c.StdinPipe() // it ends when this process does
	if err != nil {
		return nil, err
	}
	_ = in
	return c, c.Start()
}

// holds pauses the guest while the worker's note is there.
func holds(note string, vm *os.Process) {
	for held := false; ; time.Sleep(100 * time.Millisecond) {
		if _, err := os.Stat(note); (err == nil) != held {
			held = !held
			if held {
				vm.Signal(unix.SIGUSR1)
			} else {
				vm.Signal(unix.SIGUSR2)
			}
		}
	}
}
