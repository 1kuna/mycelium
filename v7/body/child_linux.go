package body

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const maxOutput = 256 << 20

// Run runs c in the view mounted at dir: its own processes, users' ids as at
// home, no network, and nothing of this machine but a processor and memory.
func (v *View) Run(dir string, c Child) (e Ending) {
	c.Root = dir + "/m"
	cmd := exec.Command("/proc/self/exe")
	cmd.Args = []string{insideName}
	cmd.Env = []string{}
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWPID | syscall.CLONE_NEWNS | syscall.CLONE_NEWUTS | syscall.CLONE_NEWIPC}
	if !c.Net {
		cmd.SysProcAttr.Cloneflags |= syscall.CLONE_NEWNET
	}
	sr, sw, err := os.Pipe()
	if err != nil {
		return Ending{Why: "here: " + err.Error()}
	}
	vr, vw, err := os.Pipe()
	if err != nil {
		return Ending{Why: "here: " + err.Error()}
	}
	cmd.ExtraFiles = []*os.File{sr, vw}
	var mu sync.Mutex
	var outs []Out
	var wg sync.WaitGroup
	size := 0
	pipe := func(fd uint32) *os.File {
		pr, pw, err := os.Pipe()
		if c.TTY[int(fd)] != nil {
			pr, pw, err = terminal(c.TTY[int(fd)])
		}
		if err != nil {
			v.Distrust("here: " + err.Error())
			return nil
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer pr.Close()
			b := make([]byte, 64<<10)
			for {
				n, err := pr.Read(b)
				if n > 0 && c.Emit != nil {
					c.Emit(Out{fd, b[:n]})
				} else if n > 0 {
					mu.Lock()
					if size += n; size > maxOutput {
						mu.Unlock()
						v.Distrust("printed more than is worth sending")
						return
					}
					if k := len(outs); k > 0 && outs[k-1].FD == fd {
						outs[k-1].Data = append(outs[k-1].Data, b[:n]...)
					} else {
						outs = append(outs, Out{fd, bytes.Clone(b[:n])})
					}
					mu.Unlock()
				}
				if err != nil {
					return
				}
			}
		}()
		return pw
	}
	o1 := pipe(1)
	o2 := o1
	if !c.Same {
		o2 = pipe(2)
	}
	cmd.Stdout, cmd.Stderr = o1, o2
	in := "/dev/null"
	switch {
	case c.TTY[0] != nil:
		in = c.Root + "/" + Special // nobody is typing here: reading it ends the trust
	case c.Stdin != "":
		in = c.Root + c.Stdin
	}
	if f, err := os.Open(in); err == nil {
		defer f.Close()
		cmd.Stdin = f
	} else {
		v.Distrust("can't read its input: " + err.Error())
	}
	err = cmd.Start()
	sr.Close()
	vw.Close()
	o1.Close()
	if o2 != o1 {
		o2.Close()
	}
	if err != nil {
		return Ending{Why: "here: " + err.Error()}
	}
	v.OnDistrust(func() { _ = cmd.Process.Kill() })
	if c.Started != nil {
		c.Started(func(s syscall.Signal) { _ = cmd.Process.Signal(s) })
	}
	_ = json.NewEncoder(sw).Encode(c)
	sw.Close()
	vb, _ := io.ReadAll(vr)
	vr.Close()
	wg.Wait()
	_ = cmd.Wait()
	_ = json.Unmarshal(vb, &e)
	if e.Why == "" && e.Ended == 0 {
		e.Why = "stopped without a verdict"
	}
	if _, _, _, why := v.Seen(); why != "" {
		e.Why = why
	}
	e.Out = outs
	return e
}

// terminal is a terminal of the same size as the one at home. It changes
// nothing that is written to it: the real one will.
func terminal(w *unix.Winsize) (*os.File, *os.File, error) {
	m, err := os.OpenFile("/dev/pts/ptmx", os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		return nil, nil, err
	}
	fd := int(m.Fd())
	n, err := unix.IoctlGetInt(fd, unix.TIOCGPTN)
	if err == nil {
		err = unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0)
	}
	var s *os.File
	if err == nil {
		s, err = os.OpenFile(fmt.Sprintf("/dev/pts/%d", n), os.O_RDWR|unix.O_NOCTTY, 0)
	}
	if err != nil {
		m.Close()
		return nil, nil, err
	}
	_ = unix.IoctlSetWinsize(fd, unix.TIOCSWINSZ, w)
	if t, err := unix.IoctlGetTermios(int(s.Fd()), unix.TCGETS); err == nil {
		t.Oflag &^= unix.OPOST
		_ = unix.IoctlSetTermios(int(s.Fd()), unix.TCSETS, t)
	}
	return m, s, nil
}

const (
	insideName = "myce-inside"
	becomeName = "myce-become"
)

// Reexec continues as one of the steps between a guest and a child. It must
// be called first in main.
func Reexec() {
	switch os.Args[0] {
	case insideName:
		inside()
	case becomeName:
		become()
	}
}

func must(what string, err error) {
	if err != nil {
		_ = json.NewEncoder(os.NewFile(4, "v")).Encode(Ending{Why: "here: " + what + ": " + err.Error()})
		os.Exit(1)
	}
}

// inside is the first process of a child's private world.
func inside() {
	var s Child
	sb, _ := io.ReadAll(os.NewFile(3, "s"))
	must("spec", json.Unmarshal(sb, &s))
	must("mounts", unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))
	must("proc", unix.Mount("proc", s.Root+"/proc", "proc", unix.MS_NOSUID, ""))
	must("sys", unix.Mount("/sys", s.Root+"/sys", "", unix.MS_BIND|unix.MS_REC, ""))
	if !s.Alone { // there it can't be written already
		must("sys", unix.Mount("", s.Root+"/sys", "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""))
	}
	if !s.Whole {
		must("cpu", unix.Mount(s.Root+"/"+Special, s.Root+"/proc/cpuinfo", "", unix.MS_BIND, ""))
	}
	must("dev", devices(s.Root+"/dev"))
	for _, d := range s.Hold {
		if st, err := os.Stat(s.Root + d); err == nil && st.IsDir() {
			must("folder "+d, unix.Mount("tmpfs", s.Root+d, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "mode=1777"))
		}
	}
	for _, b := range s.Bind {
		must("folder "+b[1], os.MkdirAll(s.Root+b[1], 0o755))
		must("folder "+b[1], unix.Mount(b[0], s.Root+b[1], "", unix.MS_BIND, ""))
	}
	_ = unix.Sethostname([]byte(s.Uname[0]))
	loUp()
	sp, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	must("pair", err)
	c := exec.Command("/proc/self/exe")
	c.Args, c.Env = []string{becomeName}, []string{}
	c.Stdin, c.Stdout, c.Stderr = os.Stdin, os.Stdout, os.Stderr
	pr, pw, err := os.Pipe()
	must("pipe", err)
	c.ExtraFiles = []*os.File{pr, os.NewFile(uintptr(sp[1]), "p")}
	gs := make([]uint32, len(s.Groups))
	for i, g := range s.Groups {
		gs[i] = uint32(g)
	}
	root := s.Root
	if s.Whole { // a real root: programs in a chroot can't make sandboxes of their own
		must("root", unix.Chdir(s.Root))
		must("root", unix.Mount(".", "/", "", unix.MS_MOVE, ""))
		must("root", unix.Chroot("."))
		root = ""
	}
	c.SysProcAttr = &syscall.SysProcAttr{Chroot: root, Credential: &syscall.Credential{Uid: uint32(s.UID), Gid: uint32(s.GID), Groups: gs}}
	if s.Alone {
		c.SysProcAttr.Cloneflags = syscall.CLONE_NEWUSER
		c.SysProcAttr.UidMappings = []syscall.SysProcIDMap{{ContainerID: s.UID, HostID: 0, Size: 1}}
		c.SysProcAttr.GidMappings = []syscall.SysProcIDMap{{ContainerID: s.GID, HostID: 0, Size: 1}}
		c.SysProcAttr.Credential.Groups, c.SysProcAttr.Credential.NoSetGroups = nil, true
	}
	c.Dir = "/"
	must("start", c.Start())
	pr.Close()
	_, _ = pw.Write(sb)
	pw.Close()
	oob := make([]byte, 64)
	if s.Whole {
		whole(c)
	}
	_, n, _, _, err := unix.Recvmsg(sp[0], make([]byte, 1), oob, 0)
	must("gate", err)
	ms, err := unix.ParseSocketControlMessage(oob[:n])
	must("gate", err)
	if len(ms) == 0 {
		must("gate", fmt.Errorf("no listener"))
	}
	fds, err := unix.ParseUnixRights(&ms[0])
	must("gate", err)
	vf := os.NewFile(4, "v")
	var once sync.Once
	finish := func(e Ending) {
		once.Do(func() { _ = json.NewEncoder(vf).Encode(e); os.Exit(0) })
		select {}
	}
	go watchCalls(fds[0], &s, func(why string) { finish(Ending{Why: why}) })
	began := time.Now().UnixNano()
	_, _ = unix.Write(sp[0], []byte{1})
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, 0, nil)
		if err == syscall.EINTR {
			continue
		}
		must("wait", err)
		if pid != c.Process.Pid {
			continue
		}
		e := Ending{Code: ws.ExitStatus(), Began: began, Ended: time.Now().UnixNano()}
		if ws.Signaled() {
			e.Why = "died: " + ws.Signal().String()
		}
		for i := 0; e.Why == "" && others(s.Root); i++ {
			if i == 25 {
				e.Why = "left something running"
			}
			time.Sleep(2 * time.Millisecond)
			_, _ = syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
		}
		finish(e)
	}
}

// whole looks after a job's main process: signals go to it, orphans are
// reaped, and when it ends so does everything it left behind.
func whole(c *exec.Cmd) {
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGUSR1, syscall.SIGUSR2)
	go func() {
		for s := range sig {
			_ = syscall.Kill(-c.Process.Pid, s.(syscall.Signal))
		}
	}()
	began := time.Now().UnixNano()
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, 0, nil)
		if err == syscall.EINTR {
			continue
		}
		must("wait", err)
		if pid != c.Process.Pid {
			continue
		}
		e := Ending{Code: ws.ExitStatus(), Began: began, Ended: time.Now().UnixNano()}
		if ws.Signaled() {
			e.Code, e.Signal = 128+int(ws.Signal()), int(ws.Signal())
		}
		must("verdict", json.NewEncoder(os.NewFile(4, "v")).Encode(e))
		os.Exit(0)
	}
}

// devices gives a child the devices every program may expect and no others.
func devices(at string) error {
	if err := unix.Mount("dev", at, "tmpfs", unix.MS_NOSUID, "mode=755,size=64k"); err != nil {
		return err
	}
	for _, d := range []string{"null", "zero", "full", "random", "urandom", "tty"} {
		f, err := os.Create(at + "/" + d)
		if err != nil {
			return err
		}
		f.Close()
		if err := unix.Mount("/dev/"+d, at+"/"+d, "", unix.MS_BIND, ""); err != nil {
			return err
		}
	}
	for n, t := range map[string]string{"fd": "/proc/self/fd", "stdin": "/proc/self/fd/0", "stdout": "/proc/self/fd/1", "stderr": "/proc/self/fd/2", "ptmx": "pts/ptmx"} {
		if err := os.Symlink(t, at+"/"+n); err != nil {
			return err
		}
	}
	for n, fs := range map[string][2]string{"shm": {"tmpfs", "mode=1777"}, "pts": {"devpts", "newinstance,ptmxmode=0666,mode=620"}} {
		if err := os.Mkdir(at+"/"+n, 0o755); err != nil {
			return err
		}
		if err := unix.Mount(n, at+"/"+n, fs[0], unix.MS_NOSUID, fs[1]); err != nil {
			return err
		}
	}
	return nil
}

func others(root string) bool {
	es, _ := os.ReadDir(root + "/proc")
	for _, e := range es {
		if n, err := strconv.Atoi(e.Name()); err == nil && n != 1 {
			return true
		}
	}
	return false
}

func loUp() {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
	if err != nil {
		return
	}
	defer unix.Close(fd)
	if r, err := unix.NewIfreq("lo"); err == nil {
		r.SetUint16(unix.IFF_UP | unix.IFF_RUNNING)
		_ = unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, r)
	}
}

func become() {
	runtime.LockOSThread()
	quit := func(err error) {
		if err != nil {
			fmt.Fprintln(os.Stderr, "myce:", err)
			os.Exit(126)
		}
	}
	var s Child
	b, _ := io.ReadAll(os.NewFile(3, "s"))
	quit(json.Unmarshal(b, &s))
	syscall.Umask(s.Umask)
	quit(os.Chdir(s.Cwd))
	if s.Whole {
		_, _ = syscall.Setsid()
		unix.CloseOnExec(3)
		unix.CloseOnExec(4)
		os.Clearenv()
		for _, e := range s.Env {
			k, val, _ := strings.Cut(e, "=")
			_ = os.Setenv(k, val)
		}
		p, err := exec.LookPath(s.Path) // by the job's own PATH
		if err != nil {
			fmt.Fprintln(os.Stderr, "myce:", err)
			os.Exit(127)
		}
		quit(fmt.Errorf("%s: %w", p, syscall.Exec(p, s.Argv, s.Env)))
	}
	fd, err := Filter(unix.SECCOMP_RET_USER_NOTIF, unix.SECCOMP_FILTER_FLAG_NEW_LISTENER, nrUname, nrConnect)
	quit(err)
	quit(unix.Sendmsg(4, []byte{1}, unix.UnixRights(fd), nil, 0))
	_, _ = unix.Read(4, make([]byte, 1))
	unix.CloseOnExec(3)
	unix.CloseOnExec(4)
	unix.CloseOnExec(fd)
	quit(fmt.Errorf("%s: %w", s.Path, syscall.Exec(s.Path, s.Argv, s.Env)))
}

// Filter answers the named system calls of this thread, and of everything it
// becomes or starts, with ret.
func Filter(ret uint32, flags uintptr, nrs ...uint32) (int, error) {
	f := []unix.SockFilter{{Code: 0x20, K: 4}, {Code: 0x15, Jt: 1, K: auditArch}, {Code: 6, K: unix.SECCOMP_RET_ALLOW}, {Code: 0x20, K: 0}}
	for _, n := range nrs {
		f = append(f, unix.SockFilter{Code: 0x15, Jf: 1, K: n}, unix.SockFilter{Code: 6, K: ret})
	}
	f = append(f, unix.SockFilter{Code: 6, K: unix.SECCOMP_RET_ALLOW})
	pr := unix.SockFprog{Len: uint16(len(f)), Filter: &f[0]}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return 0, err
	}
	n, _, e := syscall.RawSyscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, flags, uintptr(unsafe.Pointer(&pr)))
	if e != 0 {
		return 0, e
	}
	return int(n), nil
}

type notif struct {
	ID         uint64
	Pid, Flags uint32
	Nr         int32
	Arch       uint32
	IP         uint64
	Args       [6]uint64
}
type notifResp struct {
	ID    uint64
	Val   int64
	Error int32
	Flags uint32
}

// watchCalls answers the few questions whose true answer is at home.
func watchCalls(fd int, s *Child, distrust func(string)) {
	for {
		var n notif
		if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), unix.SECCOMP_IOCTL_NOTIF_RECV, uintptr(unsafe.Pointer(&n))); e != 0 {
			if e == syscall.EINTR || e == syscall.ENOENT {
				continue
			}
			return
		}
		resp := notifResp{ID: n.ID, Flags: unix.SECCOMP_USER_NOTIF_FLAG_CONTINUE}
		mem, err := os.OpenFile(fmt.Sprintf("%s/proc/%d/mem", s.Root, n.Pid), os.O_RDWR, 0)
		if err != nil {
			distrust("can't be watched")
		}
		switch n.Nr {
		case nrUname:
			var b [390]byte
			for i, x := range []string{"Linux", s.Uname[0], s.Uname[1], s.Uname[2], machineName, "(none)"} {
				copy(b[i*65:i*65+64], x)
			}
			if _, err := mem.WriteAt(b[:], int64(n.Args[0])); err != nil {
				distrust("asks the system's version")
			}
			resp.Flags = 0
		case nrConnect:
			b := make([]byte, min(n.Args[2], 128))
			_, _ = mem.ReadAt(b, int64(n.Args[1]))
			if why := outside(b, s.Root, n.Pid); why != "" {
				distrust(why)
			}
		}
		mem.Close()
		_, _, _ = syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), unix.SECCOMP_IOCTL_NOTIF_SEND, uintptr(unsafe.Pointer(&resp)))
	}
}

// outside says whether an address leads out of the child's own world. The
// answer only picks the reason: there is no way out of it in any case.
func outside(b []byte, root string, pid uint32) string {
	if len(b) < 4 {
		return ""
	}
	switch binary.NativeEndian.Uint16(b) {
	case unix.AF_INET, unix.AF_INET6:
		port := fmt.Sprintf(":%04X ", binary.BigEndian.Uint16(b[2:]))
		for _, f := range []string{"tcp", "tcp6", "udp", "udp6"} {
			t, _ := os.ReadFile(fmt.Sprintf("%s/proc/%d/net/%s", root, pid, f))
			for _, l := range strings.Split(string(t), "\n") {
				if w := strings.Fields(l); len(w) > 3 && strings.HasSuffix(w[1]+" ", port) && (w[3] == "0A" || w[3] == "07") {
					return ""
				}
			}
		}
		return "uses the network"
	case unix.AF_UNIX:
		if b[2] == 0 {
			t, _ := os.ReadFile(fmt.Sprintf("%s/proc/%d/net/unix", root, pid))
			if !bytes.Contains(t, append([]byte("@"), bytes.TrimRight(b[3:], "\x00")...)) {
				return "talks to a program at home"
			}
			return ""
		}
		p, _, _ := strings.Cut(string(b[2:]), "\x00")
		if !filepath.IsAbs(p) {
			d, _ := os.Readlink(fmt.Sprintf("%s/proc/%d/cwd", root, pid))
			p = filepath.Join(strings.TrimPrefix(d, root), p)
		}
		var st syscall.Stat_t
		up := filepath.Join(filepath.Dir(root), "u", p)
		if syscall.Lstat(up, &st) != nil && syscall.Stat(root+p, &st) == nil && st.Mode&syscall.S_IFMT == syscall.S_IFSOCK {
			return "talks to a program at home"
		}
	case unix.AF_VSOCK, unix.AF_NETLINK, unix.AF_UNSPEC:
	default:
		return "uses an unusual connection"
	}
	return ""
}
