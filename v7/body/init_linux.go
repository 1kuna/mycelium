package body

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Room is where a guest keeps what isn't the job's to see.
const Room = "/myce"

// IsGuest reports whether this program is the whole system of a guest.
func IsGuest() bool { return os.Getpid() == 1 && len(os.Args) > 0 && os.Args[0] == "/init" }

// Guest runs a guest until the machine stops it. serve gets each connection
// from there.
func Guest(serve func(io.ReadWriteCloser)) {
	if err := reroot(); err != nil {
		fmt.Println("root:", err)
	}
	for _, m := range [][4]string{{"proc", "/proc", "proc", ""}, {"sys", "/sys", "sysfs", ""}, {"dev", "/dev", "devtmpfs", ""}, {"myce", Room, "tmpfs", "size=70%"},
		{"shm", "/dev/shm", "tmpfs", "mode=1777"}, {"pts", "/dev/pts", "devpts", ""}, {"groups", groups, "cgroup2", ""}} {
		_ = os.MkdirAll(m[1], 0o755)
		if err := unix.Mount(m[0], m[1], m[2], 0, m[3]); err != nil && err != unix.EBUSY {
			fmt.Println("mount", m[1], err)
		}
	}
	// A program may ask for far more memory than it uses. Where it came from,
	// with more of it, that was given; what it does use is still limited.
	_ = os.WriteFile("/proc/sys/vm/overcommit_memory", []byte("1"), 0)
	// A job that starts very many processes gets no number twice.
	_ = os.WriteFile("/proc/sys/kernel/pid_max", []byte("4194304"), 0)
	_ = unix.Setrlimit(unix.RLIMIT_NOFILE, &unix.Rlimit{Cur: 1 << 16, Max: 1 << 16})
	_ = unix.Sethostname([]byte("guest"))
	go lean()
	fmt.Println("guest up", time.Now().UTC().Format(time.TimeOnly))
	listen(serve)
}

const groups = Room + "/groups"

// Limit is the group a job runs in. Its processes together get no more memory
// than limit, if that isn't 0. The guest's own share isn't in it, as a
// machine's own isn't in a job's.
func Limit(limit uint64) (string, error) {
	const at = groups + "/job"
	err := errors.Join(os.WriteFile(groups+"/cgroup.subtree_control", []byte("+memory"), 0), os.Mkdir(at, 0o700))
	if err != nil || limit == 0 {
		return at, err
	}
	return at, errors.Join(os.WriteFile(at+"/memory.oom.group", []byte("1"), 0), os.WriteFile(at+"/memory.max", fmt.Append(nil, limit), 0))
}

// Limited reports whether a process of such a group was killed for its limit.
func Limited(group string) bool {
	b, _ := os.ReadFile(group + "/memory.events")
	for l := range strings.Lines(string(b)) {
		if n, ok := strings.CutPrefix(l, "oom_kill "); ok {
			return strings.TrimSpace(n) != "0"
		}
	}
	return false
}

// lean keeps the guest's own copy of file contents small. Linux fills all the
// memory it has with them, and what a guest has touched its machine can't
// take back; the same contents in the machine's cache it can.
func lean() {
	total, _ := files()
	keep := max(total/16, 256<<20)
	_ = os.WriteFile("/proc/sys/vm/dirty_bytes", fmt.Append(nil, keep/2), 0)
	_ = os.WriteFile("/proc/sys/vm/dirty_background_bytes", fmt.Append(nil, keep/4), 0)
	for ; ; time.Sleep(50 * time.Millisecond) {
		if _, now := files(); now > keep {
			// It says so when it finds less than that; the next look asks again.
			_ = os.WriteFile(groups+"/memory.reclaim", fmt.Append(nil, now-keep+keep/4), 0)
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

func listen(serve func(io.ReadWriteCloser)) {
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
