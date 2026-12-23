package one

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
)

// The tracer stops each process of the command at one moment only: when it
// is about to become another program. It knows nothing about make, xargs or
// any other tool.

type proc struct {
	slot  *child // the waiting place it, or the process it came from, took
	owner bool
	from  int  // the process that started it
	busy  int  // children of its own under way now
	shows bool // counted in its parent's busy
}

// held says it runs inside a place already taken.
func (p *proc) held() bool { return p.slot != nil && !p.slot.starter }

type tracer struct {
	h      *home
	wide   func() int // how many children could be under way at once
	stand  string     // the stand-in program
	procs  map[int]*proc
	early  map[int]bool   // stopped before its parent's fork was reported
	at     map[int]int    // process -> thread waiting at the gate
	ok     map[int]bool   // its next exec has been decided
	swap   map[int]*child // on its way to becoming the stand-in
	parked map[int]*child // the stand-in, stopped before its first instruction
	base   map[string]bool
	mu     sync.Mutex
	todo   []func()
	nap    int
	pids   sync.Map
	first  bool
	root   int
}

const (
	napName = "myce-nap"
	armName = "myce-arm"
)

// Reexec continues as one of this package's helper processes. It must be
// called first in main.
func Reexec() {
	switch os.Args[0] {
	case napName:
		for {
			_ = syscall.Pause()
		}
	case armName:
		arm(os.Args[1:])
	case spreadName:
		code, err := spread(os.Args[1], os.Args[2], os.Args[3:])
		if err != nil {
			fmt.Fprintln(os.Stderr, "myce:", err)
		}
		os.Exit(code)
	}
}

func newTracer(h *home, wide func() int) (*tracer, error) {
	stand, err := standIn()
	return &tracer{h: h, wide: wide, stand: stand, procs: map[int]*proc{}, early: map[int]bool{}, at: map[int]int{}, ok: map[int]bool{},
		swap: map[int]*child{}, parked: map[int]*child{}, base: map[string]bool{}}, err
}

// standIn is a program that does nothing. A process whose work is done
// elsewhere becomes it, so whoever started it sees its start, its output and
// its end as usual. It never runs by itself: the tracer keeps it stopped and
// has it make one system call, to exit or to become the real program.
func standIn() (string, error) {
	const base = 0x400000
	code := standInCode
	b := make([]byte, 64+2*56, 64+2*56+len(code))
	le := binary.LittleEndian
	copy(b, "\x7fELF\x02\x01\x01")
	le.PutUint16(b[16:], 2) // executable
	le.PutUint16(b[18:], elfMachine)
	le.PutUint32(b[20:], 1)
	le.PutUint64(b[24:], base+uint64(len(b)))
	le.PutUint64(b[32:], 64)
	le.PutUint16(b[52:], 64)
	le.PutUint16(b[54:], 56)
	le.PutUint16(b[56:], 2)
	p := b[64:]
	le.PutUint32(p, 1) // load, read and execute
	le.PutUint32(p[4:], 5)
	le.PutUint64(p[16:], base)
	le.PutUint64(p[24:], base)
	le.PutUint64(p[32:], uint64(cap(b)))
	le.PutUint64(p[40:], uint64(cap(b)))
	le.PutUint64(p[48:], 0x10000)
	le.PutUint32(p[56:], 0x6474e551) // a stack that can't be executed
	le.PutUint32(p[60:], 6)
	b = append(b, code...)
	fd, err := unix.MemfdCreate("myce", unix.MFD_CLOEXEC)
	if err != nil {
		return "", err
	}
	defer unix.Close(fd)
	if _, err := unix.Write(fd, b); err != nil {
		return "", err
	}
	ro, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", fd), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	return fmt.Sprintf("/proc/%d/fd/%d", os.Getpid(), ro), err
}

const standInEntry = 0x400000 + 64 + 2*56

// do runs f on the tracing thread, the only one allowed to touch stopped
// processes.
func (t *tracer) do(f func()) {
	t.mu.Lock()
	t.todo = append(t.todo, f)
	first, nap := len(t.todo) == 1, t.nap
	t.mu.Unlock()
	if first && nap != 0 {
		_ = syscall.Kill(nap, syscall.SIGURG)
	}
}

func (t *tracer) drain() {
	for {
		t.mu.Lock()
		fs := t.todo
		t.todo = nil
		t.mu.Unlock()
		if len(fs) == 0 {
			return
		}
		for _, f := range fs {
			f()
		}
	}
}

// cpu is the processor time of the command's processes in ticks, with that
// of the ones they have already waited for.
func (t *tracer) cpu() (n int64) {
	t.pids.Range(func(k, _ any) bool {
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", k))
		if i := bytes.LastIndexByte(b, ')'); i > 0 {
			if f := strings.Fields(string(b[i+1:])); len(f) > 15 {
				for _, x := range f[11:15] {
					v, _ := strconv.ParseInt(x, 10, 64)
					n += v
				}
			}
		}
		return true
	})
	return
}

func start(argv ...string) (int, error) {
	c := exec.Command("/proc/self/exe")
	c.Args = argv
	c.Stdin, c.Stdout, c.Stderr = os.Stdin, os.Stdout, os.Stderr
	c.SysProcAttr = &syscall.SysProcAttr{Ptrace: true}
	if err := c.Start(); err != nil {
		return 0, err
	}
	var ws syscall.WaitStatus
	if _, err := syscall.Wait4(c.Process.Pid, &ws, syscall.WALL, nil); err != nil {
		return 0, err
	}
	return c.Process.Pid, syscall.PtraceSetOptions(c.Process.Pid, unix.PTRACE_O_TRACESECCOMP|unix.PTRACE_O_TRACEFORK|unix.PTRACE_O_TRACEVFORK|
		unix.PTRACE_O_TRACECLONE|unix.PTRACE_O_TRACEEXEC|unix.PTRACE_O_EXITKILL|unix.PTRACE_O_TRACESYSGOOD)
}

// run runs the command and returns its exit code, or an error when it was
// never started.
func (t *tracer) run(path string, args []string) (int, error) {
	runtime.LockOSThread()
	for fd := range 1024 {
		if s, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd)); err == nil {
			t.base[s] = true
		}
	}
	nap, err := start(napName)
	if err != nil {
		return 0, err
	}
	_ = syscall.PtraceCont(nap, 0)
	t.mu.Lock()
	t.nap = nap
	t.mu.Unlock()
	if t.root, err = start(append([]string{armName, path}, args...)...); err != nil {
		return 0, err
	}
	t.procs[t.root] = &proc{}
	t.pids.Store(t.root, true)
	_ = syscall.PtraceCont(t.root, 0)
	for {
		t.drain()
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, syscall.WALL, nil)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return 0, err
		}
		switch {
		case pid == nap:
			if ws.Stopped() {
				_ = syscall.PtraceCont(nap, 0)
			}
		case ws.Exited() || ws.Signaled():
			t.ended(pid)
			if pid == t.root {
				if ws.Signaled() {
					return 128 + int(ws.Signal()), nil
				}
				return ws.ExitStatus(), nil
			}
		case ws.Stopped():
			t.stopped(pid, ws)
		}
	}
}

func (t *tracer) ended(pid int) {
	p := t.procs[pid]
	if p == nil {
		return // a thread
	}
	delete(t.procs, pid)
	delete(t.ok, pid)
	delete(t.at, pid)
	delete(t.swap, pid)
	delete(t.parked, pid)
	t.pids.Delete(pid)
	if q := t.procs[p.from]; q != nil && p.shows {
		q.busy--
	}
	if p.owner {
		go t.h.ended(p.slot)
	}
}

func tgid(tid int) int {
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", tid))
	return field(b, "Tgid:", 10)
}

func field(b []byte, name string, base int) int {
	i := bytes.Index(b, []byte(name))
	if i < 0 {
		return -1
	}
	f := strings.Fields(string(b[i+len(name) : min(len(b), i+len(name)+40)]))
	if len(f) == 0 {
		return -1
	}
	n, _ := strconv.ParseUint(f[0], base, 64)
	return int(n)
}

func (t *tracer) stopped(tid int, ws syscall.WaitStatus) {
	sig := ws.StopSignal()
	switch int(ws) >> 16 {
	case unix.PTRACE_EVENT_FORK, unix.PTRACE_EVENT_VFORK, unix.PTRACE_EVENT_CLONE:
		n, _ := syscall.PtraceGetEventMsg(tid)
		kid := int(n)
		if g := tgid(kid); g == kid || g < 0 {
			np := &proc{from: tgid(tid)}
			if p := t.procs[np.from]; p != nil {
				np.slot = p.slot
			}
			t.procs[kid] = np
			t.pids.Store(kid, true)
		} else {
			t.procs[-kid] = nil // a thread: known, holds nothing
		}
		if t.early[kid] {
			delete(t.early, kid)
			_ = syscall.PtraceCont(kid, 0)
		}
		_ = syscall.PtraceCont(tid, 0)
	case unix.PTRACE_EVENT_SECCOMP:
		t.gate(tid)
	case unix.PTRACE_EVENT_EXEC:
		if t.swap[tid] != nil {
			_ = syscall.PtraceSyscall(tid, 0) // to the end of the exec itself
			return
		}
		_ = syscall.PtraceCont(tid, 0)
	default:
		switch {
		case sig == syscall.SIGTRAP|0x80:
			c := t.swap[tid]
			if c == nil {
				_ = syscall.PtraceCont(tid, 0)
				return
			}
			delete(t.swap, tid)
			if s, _ := os.Readlink(fmt.Sprintf("/proc/%d/exe", tid)); !strings.Contains(s, "memfd:myce") {
				// It could not become the stand-in, and saw that as its exec failing.
				t.h.fatal("could not hold %s for another computer", c.path)
				return
			}
			t.parked[tid] = c
			close(c.parked)
		case sig == syscall.SIGSTOP:
			_, isProc := t.procs[tid]
			_, isThread := t.procs[-tid]
			if !isProc && !isThread {
				t.early[tid] = true
				return
			}
			delete(t.procs, -tid)
			_ = syscall.PtraceCont(tid, 0)
		case sig == syscall.SIGTRAP:
			_ = syscall.PtraceCont(tid, 0)
		default:
			_ = syscall.PtraceCont(tid, int(sig))
		}
	}
}

func peek(pid int, addr uint64, b []byte) int {
	n, _ := unix.ProcessVMReadv(pid, []unix.Iovec{{Base: &b[0], Len: uint64(len(b))}}, []unix.RemoteIovec{{Base: uintptr(addr), Len: len(b)}}, 0)
	return n
}

func str(pid int, addr uint64) string {
	var out []byte
	for {
		b := make([]byte, 4096-addr%4096)
		n := peek(pid, addr, b)
		if n <= 0 {
			return string(out)
		}
		if i := bytes.IndexByte(b[:n], 0); i >= 0 {
			return string(append(out, b[:i]...))
		}
		out, addr = append(out, b[:n]...), addr+uint64(n)
	}
}

func strs(pid int, addr uint64) (out []string) {
	for ; addr != 0; addr += 8 {
		var b [8]byte
		if peek(pid, addr, b[:]) != 8 {
			return
		}
		p := binary.LittleEndian.Uint64(b[:])
		if p == 0 {
			return
		}
		out = append(out, str(pid, p))
	}
	return
}

func (t *tracer) gate(tid int) {
	r, err := getregs(tid)
	if err != nil {
		return
	}
	pid := tgid(tid)
	p := t.procs[pid]
	pass := func() { _ = syscall.PtraceCont(tid, 0) }
	if p == nil {
		pass()
		return
	}
	if r.nr() == nrAffinity {
		if n := t.wide(); (!p.held() || asksForParent(pid)) && r.arg(0) == 0 && r.arg(1) >= 8 && n > 0 {
			// Whoever starts the children hears how many could be under way
			// at once on all the computers together.
			mask := make([]byte, 8)
			for i := range min(n, 64) {
				mask[i/8] |= 1 << (i % 8)
			}
			_, _ = syscall.PtracePokeData(tid, uintptr(r.arg(2)), mask)
			r.answer(tid, 8)
		}
		pass()
		return
	}
	if t.ok[pid] {
		delete(t.ok, pid)
		pass()
		return
	}
	if r.nr() == nrExecveat {
		pass()
		return
	}
	path := str(pid, r.arg(0))
	cwd, _ := os.Readlink(fmt.Sprintf("/proc/%d/cwd", pid))
	if !filepath.IsAbs(path) {
		path = filepath.Join(cwd, path)
	}
	st, err := os.Stat(path)
	if err != nil || st.IsDir() || st.Mode()&0o111 == 0 {
		pass() // it will fail, as it should
		return
	}
	if st.Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 && os.Getuid() != 0 {
		// A traced program can't gain privileges. Saying so beats letting it
		// fail for a reason nobody would guess.
		t.h.say("%s needs privileges it can't gain in a command run with myce; run the same command again and myce will leave it whole", path)
		learn(t.h.command, habit{Stays: true})
	}
	if !t.first {
		t.first = true // the command itself
		pass()
		return
	}
	if p.held() && !t.promotes(pid, p) {
		pass()
		return
	}
	k := t.channels(pid)
	if k.talks {
		pass()
		return
	}
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	c := &child{pid: pid, stay: k.stay, parked: make(chan struct{}), gone: make(chan struct{}),
		Child: body.Child{Path: path, Cwd: cwd, Argv: strs(pid, r.arg(1)), Env: strs(pid, r.arg(2)), Umask: field(b, "Umask:", 8), Same: k.same, Stdin: k.stdin, TTY: k.tty}}
	c.path = path
	c.kind = kind(c)
	p.slot, p.owner = c, true
	t.at[pid] = tid
	go t.h.add(c)
}

// promotes notices a child that starts several children at once. It was
// given one place as if it were one piece of work; it gives that up and its
// children wait for their own.
func (t *tracer) promotes(pid int, p *proc) bool {
	q := t.procs[p.from]
	if q == nil || p.owner || p.shows {
		return false
	}
	if t.channels(pid).talks {
		return false
	}
	p.shows = true
	if q.busy++; q.busy < 2 {
		return false
	}
	c := p.slot
	c.starter = true
	for _, o := range t.procs {
		if o != nil && o.owner && o.slot == c {
			o.owner = false
		}
	}
	go t.h.starts(c)
	return true
}

func asksForParent(pid int) bool {
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/comm", pid))
	return strings.TrimSpace(string(b)) == "nproc"
}

// kind groups children expected to cost about the same.
func kind(c *child) string {
	k := filepath.Base(c.path)
	if len(c.Argv) > 2 && c.Argv[1] == "-c" {
		f := strings.Fields(c.Argv[2])
		for i, w := range f {
			if !strings.Contains(w, "=") && !strings.HasPrefix(w, "-") {
				k += ":" + filepath.Base(w)
				if i+1 < len(f) && len(f) < 6 {
					k += " " + f[i+1]
				}
				break
			}
		}
	}
	return k
}

type channels struct {
	talks bool // holds a private channel to a relative: must stay with it
	stay  bool // uses something only this machine has: must run here, in its turn
	same  bool
	stdin string
	tty   map[int]*unix.Winsize
}

// channels asks what the process holds open. One that inherited a private
// channel is in conversation with a relative and stays here; so does one fed
// through a live pipe.
func (t *tracer) channels(pid int) (k channels) {
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	es, _ := os.ReadDir(dir)
	var out, errw string
	for _, e := range es {
		fd, _ := strconv.Atoi(e.Name())
		at := dir + "/" + e.Name()
		s, _ := os.Readlink(at)
		info, _ := os.ReadFile(fmt.Sprintf("/proc/%d/fdinfo/%d", pid, fd))
		flags := field(info, "flags:", 8)
		if flags&syscall.O_CLOEXEC != 0 {
			continue
		}
		if fd < 3 && !strings.HasPrefix(s, "pipe:") {
			if w := winsize(at, s); w != nil {
				if k.tty == nil {
					k.tty = map[int]*unix.Winsize{}
				}
				k.tty[int(fd)] = w
			}
		}
		switch fd {
		case 0:
			switch {
			case s == "/dev/null" || k.tty[0] != nil:
			case strings.HasPrefix(s, "pipe:"):
				k.talks = k.talks || !drained(at)
			case strings.HasPrefix(s, "/") && !strings.HasPrefix(s, "/dev/") && field(info, "pos:", 10) == 0 && flags&syscall.O_ACCMODE == syscall.O_RDONLY && !strings.HasSuffix(s, " (deleted)"):
				k.stdin = s
			default:
				k.stay = true
			}
		case 1:
			out = s
		case 2:
			errw = s
		default:
			if t.base[s] {
				continue
			}
			if strings.HasPrefix(s, "/") && !strings.HasPrefix(s, "/dev/") {
				k.stay = true
			} else {
				k.talks = true
			}
		}
	}
	k.same = out == errw
	k.stay = k.stay || out == "" || errw == "" // closed: a write there fails, and must
	return k
}

// winsize is the size of the terminal at a descriptor, nil when it is none.
func winsize(at, name string) *unix.Winsize {
	if !strings.HasPrefix(name, "/dev/pts/") && !strings.HasPrefix(name, "/dev/tty") && name != "/dev/console" {
		return nil
	}
	fd, err := unix.Open(at, unix.O_RDONLY|unix.O_NOCTTY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil
	}
	defer unix.Close(fd)
	w, _ := unix.IoctlGetWinsize(fd, unix.TIOCGWINSZ)
	return w
}

// drained says a pipe is empty and nobody can write to it any more.
func drained(p string) bool {
	fd, err := syscall.Open(p, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return false
	}
	defer syscall.Close(fd)
	f := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	_, _ = unix.Poll(f, 0)
	return f[0].Revents == unix.POLLHUP
}

// resume lets a process waiting at the gate become what it asked to be.
func (t *tracer) resume(pid int) {
	if tid := t.at[pid]; tid != 0 {
		delete(t.at, pid)
		_ = syscall.PtraceCont(tid, 0)
	}
}

// standAside makes a process waiting at the gate become the stand-in, with
// its own arguments, environment and channels.
func (t *tracer) standAside(c *child) {
	tid := t.at[c.pid]
	if tid == 0 {
		return
	}
	r, err := getregs(tid)
	if err != nil {
		return
	}
	a := (r.sp() - 8192) &^ 15
	_, _ = syscall.PtracePokeData(tid, uintptr(a), append([]byte(t.stand), 0))
	r.setArg(0, a)
	_ = r.set(tid)
	t.swap[c.pid] = c
	t.resume(c.pid)
}

// comeBack makes a stand-in become the real program after all.
func (t *tracer) comeBack(c *child) {
	if t.parked[c.pid] != c {
		return
	}
	delete(t.parked, c.pid)
	r, err := getregs(c.pid)
	if err != nil {
		return
	}
	sp := r.sp()
	var n [8]byte
	peek(c.pid, sp, n[:])
	argc := binary.LittleEndian.Uint64(n[:])
	path := (sp - 1024 - uint64(len(c.path))) &^ 15
	_, _ = syscall.PtracePokeData(c.pid, uintptr(path), append([]byte(c.path), 0))
	r.call(standInEntry, nrExecve, path, sp+8, sp+8+8*(argc+1))
	_ = r.set(c.pid)
	t.ok[c.pid] = true
	_ = syscall.PtraceCont(c.pid, 0)
}

// exit ends a stand-in the way the child elsewhere ended.
func (t *tracer) exit(c *child, code int) {
	if t.parked[c.pid] != c {
		return
	}
	delete(t.parked, c.pid)
	if r, err := getregs(c.pid); err == nil {
		r.call(standInEntry, nrExitGroup, uint64(code), 0, 0)
		_ = r.set(c.pid)
	}
	_ = syscall.PtraceCont(c.pid, 0)
}

// signalled lists stand-ins someone sent a signal that would have an effect.
func (t *tracer) signalled() (cs []*child) {
	for pid, c := range t.parked {
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
		pending := uint64(field(b, "SigPnd:", 16)) | uint64(field(b, "ShdPnd:", 16))
		if pending&^uint64(field(b, "SigBlk:", 16))&^uint64(field(b, "SigIgn:", 16)) != 0 {
			cs = append(cs, c)
		}
	}
	return
}

// print writes a child's output where the child would have written it.
func print(pid int, outs []body.Out) error {
	if len(outs) == 0 {
		return nil
	}
	pfd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return err
	}
	defer unix.Close(pfd)
	fds := map[uint32]int{}
	defer func() {
		for _, fd := range fds {
			unix.Close(fd)
		}
	}()
	for _, o := range outs {
		fd, ok := fds[o.FD]
		if !ok {
			if fd, err = unix.PidfdGetfd(pfd, int(o.FD), 0); err != nil {
				return err
			}
			fds[o.FD] = fd
		}
		for b := o.Data; len(b) > 0; {
			n, err := unix.Write(fd, b)
			switch err {
			case nil:
				b = b[n:]
			case unix.EINTR:
			case unix.EAGAIN:
				_, _ = unix.Poll([]unix.PollFd{{Fd: int32(fd), Events: unix.POLLOUT}}, 1000)
			default:
				return err
			}
		}
	}
	return nil
}

// arm turns the gate on for this process and all it starts, then becomes
// the command.
func arm(args []string) {
	runtime.LockOSThread()
	_, err := body.Filter(unix.SECCOMP_RET_TRACE, 0, nrExecve, nrExecveat, nrAffinity)
	if err == nil {
		err = syscall.Exec(args[0], args[1:], os.Environ())
	}
	fmt.Fprintln(os.Stderr, "myce:", args[0], err)
	os.Exit(126)
}
