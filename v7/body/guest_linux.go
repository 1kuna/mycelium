package body

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// Guests reports whether the system lets this program start guests.
func Guests() bool { return true }

type vm struct {
	at   *os.File // its folder
	c    *exec.Cmd
	over chan bool
	stop sync.Once
}

func startGuest(kernel, initrd string, m Machine, console *os.File) (guest, error) {
	if len(m.Shares) != 0 || m.Network {
		return nil, errors.New("guest: this machine can't share folders or its network with one")
	}
	// Its folder is beside its disk, so that it goes with the job's own even if
	// this process is killed.
	dir := filepath.Join(filepath.Dir(kernel), "look")
	if m.Disk != "" {
		dir = m.Disk + ".vm"
	}
	if err := errors.Join(os.RemoveAll(dir), os.Mkdir(dir, 0o700)); err != nil {
		return nil, err
	}
	at, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	g := &vm{at: at, over: make(chan bool)}
	type obj = map[string]any
	drives := []obj{}
	if m.Disk != "" {
		drives = append(drives, obj{"drive_id": "d", "path_on_host": m.Disk, "is_root_device": false, "is_read_only": false, "cache_type": "Unsafe"})
	}
	b, err := json.Marshal(obj{
		"boot-source":    obj{"kernel_image_path": kernel, "initrd_path": initrd, "boot_args": "reboot=k console=ttyS0 rdinit=/init quiet panic=1 " + options},
		"drives":         drives,
		"machine-config": obj{"vcpu_count": min(m.CPUs, 32), "mem_size_mib": m.Memory >> 21 << 1}, // it takes at most 32, and even numbers of MiB
		"vsock":          obj{"guest_cid": 3, "uds_path": "v"},
	})
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "vm.json"), b, 0o600)
	}
	if err == nil {
		// A stop is for the job, not for the machine under it.
		g.c = exec.Command("/bin/sh", "-c", `trap "" TERM INT HUP; exec "$0" --no-api --config-file "$1" --level Error`, filepath.Join(filepath.Dir(kernel), Firecracker), filepath.Join(dir, "vm.json"))
		g.c.Dir = dir
		g.c.Stdout, g.c.Stderr = console, console
		g.c.SysProcAttr = &unix.SysProcAttr{Pdeathsig: unix.SIGKILL}
		err = g.c.Start()
	}
	if err != nil {
		at.Close()
		os.RemoveAll(dir)
		return nil, err
	}
	go func() {
		_ = g.c.Wait()
		at.Close()
		os.RemoveAll(dir)
		close(g.over)
	}()
	return g, nil
}

func (g *vm) dial(port uint32) (*os.File, error) {
	c, err := net.DialTimeout("unix", fmt.Sprintf("/proc/self/fd/%d/v", g.at.Fd()), time.Second) // a socket's name has to be short
	if err != nil {
		return nil, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	fmt.Fprintf(c, "CONNECT %d\n", port)
	said, err := bufio.NewReaderSize(oneByte{c}, 16).ReadString('\n')
	if err != nil || !strings.HasPrefix(said, "OK ") {
		return nil, fmt.Errorf("guest: port %d: %q, %w", port, said, errors.Join(err, errors.New("nobody answers")))
	}
	f, err := c.(*net.UnixConn).File()
	if err == nil {
		err = unix.SetNonblock(int(f.Fd()), true)
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fd, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0) // one that waits without holding a thread
	return os.NewFile(uintptr(fd), "guest"), err
}

// oneByte keeps what follows a line for whoever reads next.
type oneByte struct{ c net.Conn }

func (o oneByte) Read(b []byte) (int, error) { return o.c.Read(b[:min(len(b), 1)]) }

// A guest here is in the job's own process tree and pauses with it.
func (g *vm) pause(bool) error { return nil }
func (g *vm) memory() uint64   { return 0 } // it counts as the job's own

func (g *vm) yield(bool) error { return nil } // it is one of the job's own processes, whose priority the worker changes
func (g *vm) wait()            { <-g.over }

// close waits until its folder is gone: the caller may end right after.
func (g *vm) close() {
	g.stop.Do(func() { _ = g.c.Process.Kill() })
	<-g.over
}
