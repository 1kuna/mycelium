package one

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/follow"
)

// spreadName is argument 0 of the process that spreads a command's children.
const spreadName = "myce-spread"

// typed is one command as its person sees it. It starts here at once, as it
// would without myce. One that is still going after a moment and has done
// nothing yet that anyone could notice also becomes a job for other machines,
// and the first of the two to end well is the one that counts. Where a
// launcher made things ready first, that goes for the program it waits for.
type typed struct {
	c      *client.Client
	token  string // from the environment, "" when this machine is attached
	path   string
	args   []string
	host   string
	kind   string
	child  body.Child // the command, or what the launcher in it started
	loud   bool
	pid    int   // of the command here
	part   int   // the process of it that has a copy elsewhere, or may get one
	began  int64 // when that did, by the clock that dates files
	spread bool
	seen   map[int]float64 // processor time its processes had used
	gone   atomic.Bool     // it gave way to its copy
	plain  bool            // it stays here
}

// Run runs the command and returns how it ended.
func Run(args []string) (int, error) {
	if off() {
		return 2, ErrOff
	}
	path, err := exec.LookPath(args[0])
	if err != nil {
		return 127, err
	}
	if path, err = filepath.Abs(path); err != nil {
		return 127, err
	}
	c, err := client.New(client.Config{Queue: os.Getenv(contract.EnvQueue), Token: os.Getenv(contract.EnvToken), RetryOutput: io.Discard})
	if err != nil {
		c, err = client.Resolve("", client.Config{RetryOutput: io.Discard})
	}
	if err != nil || os.Getenv(inside) != "" { // nothing is attached, or it is part of a job already
		return 126, syscall.Exec(path, args, os.Environ())
	}
	t := &typed{c: c, token: os.Getenv(contract.EnvToken), path: path, args: args, host: machine(), loud: terminal(2)}
	os.Unsetenv(contract.EnvToken) // no program needs it, and other machines must not see it
	os.Setenv(inside, "1")
	log.SetOutput(io.Discard) // standard error is the command's own
	if t.child, err = t.whole(); err != nil {
		return 126, err
	}
	t.kind = follow.Kind(t.child)
	return t.run()
}

func (t *typed) say(f string, a ...any) { fmt.Fprintf(os.Stderr, "myce: "+f+"\n", a...) }

// machine is this one's name in the queue.
func machine() string {
	if h := os.Getenv("MYCE_HOST"); h != "" {
		return h
	}
	if n, err := client.ReadInstalled(""); err == nil && n.Host != "" {
		return n.Host
	}
	h, _ := os.Hostname()
	h, _, _ = strings.Cut(h, ".")
	return h
}

func terminal(fd int) bool {
	_, err := unix.IoctlGetWinsize(fd, unix.TIOCGWINSZ)
	return err == nil
}

func (t *typed) run() (int, error) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGHUP)
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE) // a write says so too
	here, err := t.here()
	if err != nil {
		return 126, err
	}
	// A command that is over sooner than another machine could begin it has no
	// use for one.
	look := time.NewTimer(time.Second)
	var second *other
	var won <-chan follow.Ended
	var ended <-chan string
	letGo := func() {
		if second != nil {
			second.end(false)
			second, won, ended = nil, nil, nil
		}
	}
	defer letGo()
	// One try elsewhere is enough: what went wrong there would again.
	only := func() {
		letGo()
		t.plain = true
	}
	var before use
	for {
		select {
		case s := <-sig:
			switch {
			case here == nil:
				return 128 + int(s.(syscall.Signal)), nil
			case !t.shared(s):
				t.signal(s.(syscall.Signal))
			}
		case e := <-here:
			if t.gone.Load() { // stopped for the other copy, whose end is next
				here = nil
				continue
			}
			t.learn(false)
			return e.Code, nil
		case <-look.C:
			if here != nil {
				t.learn(true)
				part := 0
				if !t.plain && !t.spread {
					part = quiet(t.pid)
				}
				if part != t.part || part == 0 { // one that stays quiet for a moment longer is worth a copy
					letGo()
					t.part = part
					look.Reset(time.Second)
					continue
				}
			}
			now := t.uses()
			if second == nil {
				if t.began = startOf(t.part); t.began == 0 {
					t.plain = true
				} else if t.part != t.pid {
					child, ok := started(t.part, t.child)
					t.child, t.plain = child, !ok
				}
				if t.plain {
					look.Reset(time.Second)
					continue
				}
				second = t.elsewhere(ctx, now, before)
				won, ended = second.caller.Done(), second.ended
			}
			before = now
			look.Reset(time.Second)
		case e := <-won:
			if e.Why == "" {
				second.end(true)
				second, won, ended = nil, nil, nil
				if t.loud {
					t.say("ran on %s", e.Machine)
				}
				if t.part != t.pid { // whatever started it goes on from here
					look.Reset(time.Second)
					continue
				}
				return e.Code, nil
			}
			if second.cancelled(ctx) { // that is why its machine let go
				select {
				case second.ended <- cancelled:
				default: // it says so already
				}
				won = nil
				continue
			}
			only()
		case why := <-ended:
			if why == cancelled { // by someone, who meant the command
				t.say(cancelled)
				if here == nil {
					return 128 + int(syscall.SIGTERM), nil
				}
				t.signal(syscall.SIGTERM)
			}
			only()
		}
	}
}

// other is the same command on another machine.
type other struct {
	caller    *follow.Caller
	ended     chan string // why its job is over without a result
	end       func(counts bool)
	cancelled func(context.Context) bool // someone cancelled its job
}

const cancelled = "cancelled"

// elsewhere offers the command to the other machines, with what it has shown
// to use here.
func (t *typed) elsewhere(ctx context.Context, now, before use) *other {
	ctx, stop := context.WithCancel(ctx)
	id := "typed-" + strings.ToLower(rand.Text()[:16])
	o := &other{ended: make(chan string, 1)}
	o.caller = follow.NewCaller(t.child, t.hold, func(p body.Out) error {
		_, err := map[uint32]*os.File{1: os.Stdout, 2: os.Stderr}[p.FD].Write(p.Data)
		return err
	})
	o.caller.Began = t.began
	quiet, job := make(chan bool), make(chan string, 1)
	o.cancelled = func(ctx context.Context) bool {
		id := <-job
		job <- id
		ctx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		j, err := t.c.Job(ctx, id, "")
		return err == nil && j.CancelledAt != nil
	}
	o.end = func(counts bool) {
		o.caller.Over()
		stop()
		if !counts { // by its key, so that one still on its way to the queue is met too
			short, stop := context.WithTimeout(context.Background(), time.Second)
			_, _ = t.c.CancelKey(short, contract.TypedProject, id)
			stop()
		}
		<-quiet
	}
	fail := func(what string, err error) {
		select {
		case o.ended <- what + ": " + t.c.Redact(err.Error()):
		default:
		}
	}
	cache, err := os.UserCacheDir()
	state := filepath.Join(cache, "mycelium", "typed")
	if err = errors.Join(err, os.MkdirAll(state, 0o700)); err != nil {
		close(quiet)
		job <- ""
		fail("no other machine can see its files", err)
		return o
	}
	known := make(chan error, 1)
	tell := func(err error) {
		select {
		case known <- err:
		default:
		}
	}
	go func() {
		defer close(quiet)
		defer os.Remove(filepath.Join(state, id+".json"))
		tell(follow.Serve(ctx, follow.Lend{Machine: id, Identity: id + ".json", State: state, Caller: o.caller, Report: func(ctx context.Context, b contract.Body) error {
			err := t.c.Call(ctx, "POST", "/api/bodies", b, nil)
			tell(err)
			return err
		}}))
	}()
	go func() {
		if err := <-known; err != nil {
			job <- ""
			fail("the queue does not answer", err)
			return
		}
		spec := contract.Spec{Name: filepath.Base(t.child.Argv[0]), Project: contract.TypedProject, AuthoringOrigin: "command", SubmissionKey: id, JobPriority: "low", Preemptible: true,
			Run:     contract.RunSpec{Command: t.child.Argv},
			Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: float64(now.ram) / (1 << 30)},
			Targets: []contract.ExecutionTarget{{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "cpu"}},
			Typed:   &contract.Typed{Call: id, Machine: t.host}}
		if took := now.at.Sub(before.at).Seconds(); !before.at.IsZero() && took > 0 {
			spec.Needs.CPUCores = max(1, int(math.Round((now.cpu-before.cpu)/took)))
		}
		j, err := t.c.Submit(context.WithoutCancel(ctx), spec, "")
		job <- j.ID
		if err != nil {
			fail("no attached computer takes it", err)
			return
		}
		t.watch(ctx, j.ID, o.ended)
	}()
	return o
}

// watch tells when the job has ended.
func (t *typed) watch(ctx context.Context, job string, ended chan string) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
		j, err := t.c.Job(ctx, job, "")
		if err != nil || !j.State.Terminal() && j.CancelledAt == nil {
			continue
		}
		why := cancelled
		if j.CancelledAt == nil {
			why = string(j.State) + ": " + j.Reason
			select {
			case <-ctx.Done(): // its result was on its way
			case <-time.After(3 * time.Second):
			}
		}
		select {
		case ended <- why:
		default:
		}
		return
	}
}

// whole is the command with everything it has here. Nobody types for it
// anywhere else: reading what is typed here ends a run there.
func (t *typed) whole() (body.Child, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return body.Child{}, err
	}
	umask := syscall.Umask(0)
	syscall.Umask(umask)
	c := body.Child{Path: t.path, Argv: t.args, Env: os.Environ(), Cwd: cwd, Umask: umask, UID: os.Getuid(), GID: os.Getgid(), Uname: follow.Uname(), TTY: map[int]*unix.Winsize{}}
	c.Groups, _ = os.Getgroups()
	for fd := 1; fd < 3; fd++ {
		if size, err := unix.IoctlGetWinsize(fd, unix.TIOCGWINSZ); err == nil {
			c.TTY[fd] = size
		}
	}
	var a, b, in, null syscall.Stat_t
	c.Same = syscall.Fstat(1, &a) == nil && syscall.Fstat(2, &b) == nil && a.Dev == b.Dev && a.Ino == b.Ino
	if syscall.Fstat(0, &in) == nil && (syscall.Stat("/dev/null", &null) != nil || in.Rdev != null.Rdev || in.Mode&syscall.S_IFMT != syscall.S_IFCHR) {
		c.TTY[0] = &unix.Winsize{}
	}
	return c, nil
}

// shared says that the terminal sent s to the command as well.
func (t *typed) shared(s os.Signal) bool {
	if s != syscall.SIGINT && s != syscall.SIGQUIT {
		return false
	}
	tty, err := os.Open("/dev/tty")
	if err != nil {
		return false
	}
	defer tty.Close()
	pg, err := unix.IoctlGetInt(int(tty.Fd()), unix.TIOCGPGRP)
	return err == nil && pg == syscall.Getpgrp()
}

// here starts the command on this machine, as if typed without myce.
func (t *typed) here() (<-chan follow.Ended, error) {
	cmd := &exec.Cmd{Path: t.path, Args: t.args, Env: os.Environ(), Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr}
	if known := habits()[t.kind]; known.Wide && !known.Stays && t.room() {
		if exe, err := os.Executable(); err == nil {
			t.spread = true
			cmd.Path, cmd.Args = exe, append([]string{spreadName, t.kind, t.path}, t.args...)
			cmd.Env = append(cmd.Env, contract.EnvToken+"="+t.token)
		}
	}
	// What it leaves behind stays in sight for as long as this one runs.
	_ = unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	t.pid = cmd.Process.Pid
	t.part = t.pid
	done := make(chan follow.Ended, 1)
	go func() {
		_ = cmd.Wait()
		ws := cmd.ProcessState.Sys().(syscall.WaitStatus)
		e := follow.Ended{Code: ws.ExitStatus()}
		if ws.Signaled() {
			e.Code = 128 + int(ws.Signal())
		}
		done <- e
	}()
	return done, nil
}

// signal passes s to the command here, not to what spreads it.
func (t *typed) signal(s syscall.Signal) {
	if !t.spread {
		_ = syscall.Kill(t.pid, s)
		return
	}
	for p, x := range follow.Processes() {
		if x.Up == t.pid {
			_ = syscall.Kill(p, s)
		}
	}
}

// room says whether another machine has cores now that no job wants.
func (t *typed) room() bool {
	ctx, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	var bs contract.Bodies
	return t.c.Call(ctx, "GET", "/api/bodies", nil, &bs) == nil && slices.ContainsFunc(bs.Bodies, takes)
}

// takes says that a body can run this machine's processes now.
func takes(b contract.Body) bool {
	return !b.Call && !b.Donor && b.OS == runtime.GOOS && b.Arch == runtime.GOARCH && b.Places > 0
}

// family is a process and all it started that still run.
func family(root int) map[int]follow.Process {
	all, out := follow.Processes(), map[int]follow.Process{}
	kids := map[int][]int{}
	for p, x := range all {
		kids[x.Up] = append(kids[x.Up], p)
	}
	var add func(int)
	add = func(p int) {
		out[p] = all[p]
		for _, k := range kids[p] {
			add(k)
		}
	}
	add(root)
	if out[root].Up == os.Getpid() {
		for _, p := range kids[os.Getpid()] { // left behind by one that has ended
			if p != root {
				add(p)
			}
		}
	}
	return out
}

// use is what the command has used here up to a moment.
type use struct {
	at  time.Time
	ram uint64
	cpu float64
}

func (t *typed) uses() (u use) {
	if t.pid == 0 {
		return
	}
	u.at = time.Now()
	for _, p := range family(t.part) {
		u.ram, u.cpu = u.ram+p.RAM, u.cpu+p.CPU
	}
	return
}

// startOf is when a process began, by the clock that dates files, rounded down
// to a tick. 0 when that is unknown.
func startOf(pid int) int64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	f := strings.Fields(string(b[bytes.LastIndexByte(b, ')')+1:]))
	if err != nil || len(f) < 20 {
		return 0
	}
	ticks, err := strconv.ParseInt(f[19], 10, 64)
	var now, up unix.Timespec
	if errors.Join(err, unix.ClockGettime(unix.CLOCK_REALTIME, &now), unix.ClockGettime(unix.CLOCK_BOOTTIME, &up)) != nil {
		return 0
	}
	return now.Nano() - up.Nano() + ticks*int64(time.Second/100)
}

// turnedBack says that the clock was set back since the command began, so that
// a new change may look older. Keeping it right moves it far less.
func (t *typed) turnedBack() bool {
	return startOf(t.part) < t.began-int64(10*time.Millisecond)-(time.Now().UnixNano()-t.began)/1000
}

// untouched says that the command has written nowhere here, reached for
// nothing but files, and that no process of it has come and gone. The kernel
// counts no other change to files, such as a new name: Caller looks for those
// in the files' dates.
func untouched(root int) bool {
	var given []string // what whoever typed it gave it
	for fd := range 3 {
		to, _ := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
		given = append(given, to)
	}
	ps := family(root)
	for p := range ps {
		at := fmt.Sprintf("/proc/%d/", p)
		b, err := os.ReadFile(at + "io")
		if err != nil { // it has just ended, or is not this user's
			return false
		}
		for l := range bytes.Lines(b) {
			k, v, _ := bytes.Cut(bytes.TrimSpace(l), []byte(": "))
			if (string(k) == "wchar" || string(k) == "write_bytes") && string(v) != "0" {
				return false
			}
		}
		if ps[p].Lost {
			return false
		}
		maps, err := os.ReadFile(at + "maps") // what it writes in memory it shares is not counted either
		if err != nil {
			return false
		}
		for l := range bytes.Lines(maps) {
			if f := bytes.Fields(l); len(f) > 1 && len(f[1]) == 4 && f[1][1] == 'w' && f[1][3] == 's' {
				return false
			}
		}
		fds, err := os.ReadDir(at + "fd")
		if err != nil {
			return false
		}
		for _, fd := range fds {
			to, err := os.Readlink(at + "fd/" + fd.Name())
			if err != nil {
				return false
			}
			if slices.Contains(given, to) {
				continue
			}
			if strings.HasPrefix(to, "socket:") || strings.HasPrefix(to, "/dev/") && !slices.Contains(harmless, to) && !strings.HasPrefix(to, "/dev/pts/") {
				return false
			}
		}
	}
	return true
}

var harmless = []string{"/dev/null", "/dev/zero", "/dev/full", "/dev/random", "/dev/urandom", "/dev/tty"}

// hold stops the command here where it is, if it is still untouched, until
// the caller decides which of the two goes on.
func (t *typed) hold() (decide func(gone bool), ok bool) {
	var let func(bool)
	taken := false
	var held map[int]follow.Process
	all := func(s syscall.Signal) {
		for p := range held {
			_ = syscall.Kill(p, s)
		}
	}
	for try := 0; ; try++ {
		held = family(t.part)
		all(syscall.SIGSTOP)
		now, still := family(t.part), true
		for p, x := range now {
			_, had := held[p]
			still = still && had && (x.State == 'Z' || stands(p))
		}
		if still {
			break
		}
		if try == 100 {
			all(syscall.SIGCONT)
			return nil, false
		}
		time.Sleep(time.Millisecond)
	}
	whole := t.part == t.pid
	if taken = untouched(t.part) && !t.turnedBack(); taken && !whole {
		let, taken = seize(t.part)
	}
	if !taken {
		all(syscall.SIGCONT)
		return nil, false
	}
	return func(gone bool) {
		t.gone.Store(gone && whole)
		if !whole {
			if gone {
				delete(held, t.part)
				all(syscall.SIGKILL)
			}
			let(gone)
		} else if gone {
			all(syscall.SIGKILL)
		}
		if !gone {
			all(syscall.SIGCONT)
		}
	}, true
}

// stands says that every thread of a process has stopped.
func stands(pid int) bool {
	ts, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/stat", pid))
	for _, at := range ts {
		b, err := os.ReadFile(at)
		if i := bytes.LastIndexByte(b, ')'); err != nil || i < 0 || len(b) < i+3 || b[i+2] != 'T' {
			return false
		}
	}
	return len(ts) > 0
}

// habit is what running a command here has shown about its kind.
type habit struct {
	Wide  bool `json:"wide,omitempty"`  // its processes filled this machine
	Stays bool `json:"stays,omitempty"` // it gains privileges or leaves something running, which no traced program can
}

// learn notes what the command does now, or at its end what it leaves.
func (t *typed) learn(running bool) {
	if t.pid == 0 || t.spread {
		return
	}
	var h habit
	busy, now := 0, map[int]float64{}
	for p, x := range family(t.pid) {
		var st syscall.Stat_t
		if syscall.Stat(fmt.Sprintf("/proc/%d", p), &st) == nil && int(st.Uid) != os.Getuid() || !running && p != t.pid && x.State != 'Z' {
			h.Stays = true
		}
		if now[p] = x.CPU; x.CPU > t.seen[p] {
			busy++
		}
	}
	t.seen = now
	h.Wide = 4*busy >= 3*runtime.NumCPU()
	learn(t.kind, h)
}

func habits() map[string]habit {
	out := map[string]habit{}
	b, _ := os.ReadFile(habitsFile())
	_ = json.Unmarshal(b, &out)
	return out
}

func habitsFile() string {
	cache, _ := os.UserCacheDir()
	return filepath.Join(cache, "mycelium", "typed", "habits")
}

func learn(kind string, h habit) {
	known := habits()
	was := known[kind]
	now := habit{was.Wide || h.Wide, was.Stays || h.Stays}
	if now == was {
		return
	}
	known[kind] = now
	b, _ := json.Marshal(known)
	tmp := habitsFile() + "." + strconv.Itoa(os.Getpid())
	if os.WriteFile(tmp, b, 0o600) == nil {
		_ = os.Rename(tmp, habitsFile())
	}
}
