package body

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// Room is where a guest keeps views, stored files and changes.
const Room = "/myce"

// Gate is how many processes may run at once. The machine underneath moves
// it as others need more or less of it.
type Gate struct {
	mu   sync.Mutex
	cond *sync.Cond
	max  int
	used int
}

func NewGate(n int) *Gate { g := &Gate{max: n}; g.cond = sync.NewCond(&g.mu); return g }

func (g *Gate) Enter() {
	g.mu.Lock()
	for g.used >= g.max {
		g.cond.Wait()
	}
	g.used++
	g.mu.Unlock()
}

func (g *Gate) Leave() { g.mu.Lock(); g.used--; g.mu.Unlock(); g.cond.Broadcast() }
func (g *Gate) set(n int) {
	g.mu.Lock()
	g.max = n
	g.mu.Unlock()
	g.cond.Broadcast()
}

// IsGuest reports whether this program is the whole system of a guest.
func IsGuest() bool { return os.Getpid() == 1 && len(os.Args) > 0 && os.Args[0] == "/init" }

// Guest runs a guest until the machine stops it. serve gets each connection
// from a home.
func Guest(serve func(io.ReadWriteCloser, *Gate)) {
	if err := reroot(); err != nil {
		fmt.Println("root:", err)
	}
	for _, m := range [][4]string{{"proc", "/proc", "proc", ""}, {"sys", "/sys", "sysfs", ""}, {"dev", "/dev", "devtmpfs", ""}, {"myce", Room, "tmpfs", "size=70%"},
		{"shm", "/dev/shm", "tmpfs", "mode=1777"}, {"pts", "/dev/pts", "devpts", ""}} {
		_ = os.MkdirAll(m[1], 0o755)
		if err := unix.Mount(m[0], m[1], m[2], 0, m[3]); err != nil && err != unix.EBUSY {
			fmt.Println("mount", m[1], err)
		}
	}
	// A program may ask for far more memory than it uses. Where it came from,
	// with more of it, that was given; what it does use is still limited.
	_ = os.WriteFile("/proc/sys/vm/overcommit_memory", []byte("1"), 0)
	_ = unix.Setrlimit(unix.RLIMIT_NOFILE, &unix.Rlimit{Cur: 1 << 16, Max: 1 << 16})
	_ = unix.Sethostname([]byte("body"))
	go lean()
	gate := NewGate(0)
	go listen(controlPort, func(c io.ReadWriteCloser) { obey(c, gate) })
	fmt.Println("guest up", time.Now().UTC().Format(time.TimeOnly))
	listen(homePort, func(c io.ReadWriteCloser) { serve(c, gate) })
}

// lean keeps the guest's own copy of file contents small. Linux fills all the
// memory it has with them, and what a guest has touched its machine can't
// take back; the same contents in the machine's cache it can.
func lean() {
	const at = Room + "/groups"
	total, _ := files()
	keep := max(total/16, 256<<20)
	_ = os.WriteFile("/proc/sys/vm/dirty_bytes", fmt.Append(nil, keep/2), 0)
	_ = os.WriteFile("/proc/sys/vm/dirty_background_bytes", fmt.Append(nil, keep/4), 0)
	_ = os.Mkdir(at, 0o700)
	if err := unix.Mount("groups", at, "cgroup2", 0, ""); err != nil {
		fmt.Println("mount groups:", err)
		return
	}
	for ; ; time.Sleep(50 * time.Millisecond) {
		if _, now := files(); now > keep {
			// It says so when it finds less than that; the next look asks again.
			_ = os.WriteFile(at+"/memory.reclaim", fmt.Append(nil, now-keep+keep/4), 0)
		}
	}
}

// files is the guest's memory, and how much of it holds file contents that
// can be read again.
func files() (total, held uint64) {
	b, _ := os.ReadFile("/proc/meminfo")
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) > 1 {
			n, _ := strconv.ParseUint(f[1], 10, 64)
			switch f[0] {
			case "MemTotal:":
				total = n << 10
			case "Active(file):", "Inactive(file):":
				held += n << 10
			}
		}
	}
	return
}

// reroot puts a mount over the kernel's first root, which nothing may leave.
func reroot() error {
	return errors.Join(os.MkdirAll("/r", 0o755), unix.Mount("/", "/r", "", unix.MS_BIND, ""), os.Chdir("/r"),
		unix.Mount(".", "/", "", unix.MS_MOVE, ""), unix.Chroot("."), os.Chdir("/"))
}

func listen(port uint32, serve func(io.ReadWriteCloser)) {
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err == nil {
		if err = unix.Bind(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_ANY, Port: port}); err == nil {
			err = unix.Listen(fd, 64)
		}
	}
	if err != nil {
		fmt.Println("vsock:", err)
		return
	}
	for {
		c, _, err := unix.Accept4(fd, unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			fmt.Println("vsock:", err)
			return
		}
		go serve(os.NewFile(uintptr(c), "home"))
	}
}

// obey hears how many places there are and answers with the cores in use.
func obey(c io.ReadWriteCloser, g *Gate) {
	defer c.Close()
	r := bufio.NewReader(c)
	last, at := guestBusy(), time.Now()
	for {
		var n int
		if _, err := fmt.Fscanln(r, &n); err != nil {
			return
		}
		g.set(n)
		b, now := guestBusy(), time.Now()
		if d := now.Sub(at).Seconds(); d > 0 {
			fmt.Fprintf(c, "%.2f\n", (b-last)/d)
		} else {
			fmt.Fprintln(c, 0)
		}
		last, at = b, now
	}
}

func guestBusy() float64 {
	b, _ := os.ReadFile("/proc/stat")
	line, _, _ := strings.Cut(string(b), "\n")
	n := 0
	for i, f := range strings.Fields(line) {
		if v, _ := strconv.Atoi(f); i > 0 && i != 4 && i != 5 && i < 9 {
			n += v
		}
	}
	return float64(n) / 100
}
