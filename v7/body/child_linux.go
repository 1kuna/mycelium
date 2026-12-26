package body

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// Run runs c in the view mounted at dir: its own processes, users' ids as at
// home, and nothing of this guest but its devices and the folders in c.Bind.
func (v *View) Run(dir string, c Child) (e Ending) {
	c.Root = dir + "/m"
	own := append(slices.Clone(c.Own), "/dev", "/proc", "/sys")
	for _, b := range c.Bind {
		own = append(own, b[1])
	}
	v.own = own
	fd, err := unix.MemfdCreate("busy", unix.MFD_CLOEXEC)
	if err != nil {
		return Ending{Why: "here: " + err.Error()}
	}
	busy := os.NewFile(uintptr(fd), "busy")
	defer busy.Close()
	var heard *calls
	if c.Whole {
		var err error
		if heard, err = v.audit(own, busy); err != nil {
			return Ending{Why: "here: what it does can't be followed: " + err.Error()}
		}
		defer heard.end()
	}
	// settled is whether all it did until now needed no more than a guest.
	settled := func() bool {
		if err := heard.heard(); err != nil {
			v.Distrust("here: " + err.Error())
		} else if p, err := v.outside(dir+"/u", own); err != nil || p != "" {
			v.changes(dir+"/u", own, nil)
		}
		_, why := v.Seen()
		return why == ""
	}
	cmd := exec.Command("/proc/self/exe")
	cmd.Args, cmd.Env = []string{insideName}, []string{}
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWPID | syscall.CLONE_NEWNS | syscall.CLONE_NEWUTS | syscall.CLONE_NEWIPC}
	if !c.Net {
		cmd.SysProcAttr.Cloneflags |= syscall.CLONE_NEWNET
	}
	var ps [4][2]*os.File // what it is, how it ends, its output and its errors
	for i := range ps {
		r, w, err := os.Pipe()
		if err != nil {
			return Ending{Why: "here: " + err.Error()}
		}
		defer r.Close()
		defer w.Close()
		ps[i] = [2]*os.File{r, w}
	}
	spec, verdict, outs := ps[0], ps[1], ps[2:]
	cmd.ExtraFiles = []*os.File{spec[0], verdict[1], busy}
	cmd.Stdout, cmd.Stderr = outs[0][1], outs[1][1]
	for _, p := range outs {
		_ = p[1].Chown(c.UID, c.GID) // it may open its own output by name
	}
	if err := cmd.Start(); err != nil {
		return Ending{Why: "here: " + err.Error()}
	}
	spec[0].Close()
	for _, p := range ps[1:] {
		p[1].Close()
	}
	var wg sync.WaitGroup
	var ls [2]listener
	for i, p := range outs {
		ls[i] = listener{fd: uint32(i + 1), f: p[0], emit: c.Emit, b: make([]byte, 64<<10)}
		if c, err := p[0].SyscallConn(); err == nil {
			_ = c.Control(func(fd uintptr) { ls[i].at = int(fd) })
		}
		wg.Go(ls[i].listen)
	}
	v.OnDistrust(func() { _ = cmd.Process.Kill() })
	_ = json.NewEncoder(spec[1]).Encode(c)
	spec[1].Close()
	over := make(chan struct{})
	defer close(over)
	go v.changes(dir+"/u", own, over)
	go v.follows(over)
	for in := json.NewDecoder(verdict[0]); ; {
		var m Ending
		if in.Decode(&m) != nil {
			break
		}
		switch {
		case m.Up:
			c.Started(func(s syscall.Signal) { _ = cmd.Process.Signal(s) })
		case m.Stays != "":
			c.Stays(m.Stays)
		case m.Reach != "":
			v.Reach(m.Reach)
		case m.Refused != "":
			if there, err := v.home.InUse(m.Refused); there || err != nil { // unanswered, somebody may
				v.Reach("it talks to a program on its machine (" + m.Refused + ")")
			}
		case (m.Held != nil || m.Frozen != nil) && !settled():
		case m.Held != nil:
			ls[0].drain()
			ls[1].drain()
			c.Held(*m.Held, "")
		case m.NoCopy != "":
			c.Held(Frozen{}, m.NoCopy)
		default:
			e = m
		}
	}
	wg.Wait()
	_ = cmd.Wait()
	if e.Over && settled() {
		v.staleNow()
	}
	if e.Why == "" && !e.Over && e.Frozen == nil {
		e.Why = "stopped without a verdict"
	}
	if _, why := v.Seen(); why != "" {
		e.Why, e.Closed = why, v.Met()
	}
	return e
}

// listener passes on what comes through a pipe.
type listener struct {
	sync.Mutex
	fd   uint32
	f    *os.File
	at   int // its descriptor, without waiting
	emit func(Out)
	b    []byte
}

func (l *listener) listen() {
	c, err := l.f.SyscallConn()
	for err == nil {
		over := false
		err = c.Read(func(uintptr) bool {
			var some bool
			some, over = l.pass()
			return some || over
		})
		if over {
			return
		}
	}
}

// pass passes on one piece of what is there now.
func (l *listener) pass() (some, over bool) {
	l.Lock()
	defer l.Unlock()
	n, err := unix.Read(l.at, l.b)
	for err == unix.EINTR {
		n, err = unix.Read(l.at, l.b)
	}
	if n > 0 {
		l.emit(Out{l.fd, l.b[:n]})
	}
	return n > 0, n == 0 || err != nil && err != unix.EAGAIN
}

// drain returns once all that was written until now has been passed on.
func (l *listener) drain() {
	for some := true; some; some, _ = l.pass() {
	}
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

func say(e Ending) error { return json.NewEncoder(os.NewFile(4, "v")).Encode(e) }

func must(what string, err error) {
	if err != nil {
		_ = say(Ending{Why: "here: " + what + ": " + err.Error()})
		os.Exit(1)
	}
}

// inside is the first process of a child's private world.
func inside() {
	var s Child
	must("files", unix.CloseRange(3, 1<<30, unix.CLOSE_RANGE_CLOEXEC)) // what the guest has open is not the child's
	spec, _ := io.ReadAll(os.NewFile(3, "s"))
	must("spec", json.Unmarshal(spec, &s))
	must("mounts", unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))
	must("proc", unix.Mount("proc", s.Root+"/proc", "proc", unix.MS_NOSUID, ""))
	var group *os.File
	if s.Group != "" {
		var err error
		group, err = os.Open(s.Group)
		must("group", err)
	}
	must("sys", unix.Mount("/sys", s.Root+"/sys", "", unix.MS_BIND, ""))
	must("sys", unix.Mount("", s.Root+"/sys", "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""))
	must("dev", devices(s.Root+"/dev"))
	for _, b := range s.Bind {
		must("folder "+b[1], os.MkdirAll(s.Root+b[1], 0o755))
		must("folder "+b[1], unix.Mount(b[0], s.Root+b[1], "", unix.MS_BIND, ""))
	}
	_ = unix.Sethostname([]byte(s.Host))
	net, err := plug(!s.Net, s.Root+"/proc")
	must("network", err)
	whole(&s, spec, group, net)
}

// become turns into the job's program.
func become() {
	runtime.LockOSThread() // a login number and lost privileges are one thread's, and the program goes on as the thread that starts it
	quit := func(code int, err error) {
		if err != nil {
			fmt.Fprintln(os.Stderr, "myce:", err)
			os.Exit(code)
		}
	}
	var s Child
	b, _ := io.ReadAll(os.NewFile(3, "s"))
	quit(126, json.Unmarshal(b, &s))
	unix.CloseOnExec(3)
	syscall.Umask(s.Umask)
	quit(126, os.Chdir(s.Cwd))
	if s.Whole { // calls hears only of processes with a number here
		quit(126, os.WriteFile("/proc/thread-self/loginuid", []byte(strconv.Itoa(s.UID)), 0))
	}
	quit(126, unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)) // as on the machine itself
	os.Clearenv()
	for _, e := range s.Env {
		k, val, _ := strings.Cut(e, "=")
		_ = os.Setenv(k, val)
	}
	p, err := exec.LookPath(s.Path) // by the job's own PATH
	quit(127, err)
	quit(126, fmt.Errorf("%s: %w", p, syscall.Exec(p, s.Argv, s.Env)))
}

// ownDevices are what a guest has in /dev by itself.
var ownDevices = []string{"null", "zero", "full", "random", "urandom", "tty", "fd", "stdin", "stdout", "stderr", "ptmx", "pts", "shm", "net"}

// devices gives a child the devices every program may expect. All others are home's.
func devices(at string) error {
	if err := os.MkdirAll(at+"/net", 0o755); err != nil {
		return err
	}
	for _, d := range []string{"null", "zero", "full", "random", "urandom", "tty", "net/tun"} { // the freezer looks for the last one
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
		if err := os.Symlink(t, at+"/"+n); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	for n, fs := range map[string][2]string{"shm": {"tmpfs", "mode=1777"}, "pts": {"devpts", "newinstance,ptmxmode=0666,mode=620"}} {
		if err := os.MkdirAll(at+"/"+n, 0o755); err != nil {
			return err
		}
		if err := unix.Mount(n, at+"/"+n, fs[0], unix.MS_NOSUID, fs[1]); err != nil {
			return err
		}
	}
	return nil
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
