package carry

import (
	"io"
	"os/exec"
	"path/filepath"
	"strconv"

	"golang.org/x/sys/unix"
)

const starter = "guest-vm"

func ready() string { return "" }

func totalMemory() int64 { n, _ := unix.SysctlUint64("hw.memsize"); return int64(n) }

func start(g guestConfig, console io.Writer) (*exec.Cmd, error) {
	c := exec.Command(filepath.Join(Kit(), starter), g.kernel, g.initrd, g.disk, g.sock, strconv.FormatInt(g.memory, 10), strconv.Itoa(g.cpus), g.cmdline("hvc0"))
	c.Stdout, c.Stderr = console, console
	in, err := c.StdinPipe() // it ends when this process does
	if err != nil {
		return nil, err
	}
	_ = in
	return c, c.Start()
}
