//go:build unix

package one

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"golang.org/x/term"

	"mycelium/v7/body"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/follow"
)

// spreadName is argument 0 of the process that spreads a command's children.
const spreadName = "myce-spread"

// onlyOn names the one machine that may take the command, for measuring.
const onlyOn = "MYCE_ON"

// typed is one command as its person sees it.
type typed struct {
	c      *client.Client
	token  string // from the environment, "" when this machine is attached
	path   string
	args   []string
	host   string
	caller *follow.Caller
	loud   bool
	raw    func() // gives the terminal back
	start  int64  // where its input stood, -1 when it can't go back
	on     string // the only machine that may take it, "" for any
	wide   atomic.Bool
	stays  atomic.Bool
}

// Run makes the command one job in the queue and waits for it. It runs on the
// machine that has the result soonest, with this one's files; often that is
// this one, and then it runs right here.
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
	t := &typed{c: c, token: os.Getenv(contract.EnvToken), path: path, args: args, host: machine(), raw: func() {}, loud: terminal(2), on: os.Getenv(onlyOn)}
	os.Unsetenv(contract.EnvToken) // no program needs it, and other machines must not see it
	os.Setenv(inside, "1")
	log.SetOutput(io.Discard) // standard error is the command's own
	return t.run()
}

func (t *typed) say(f string, a ...any) {
	end := "\n"
	if t.loud { // it may be passing keys on as they are
		end = "\r\n"
	}
	fmt.Fprintf(os.Stderr, "myce: "+f+end, a...)
}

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
	id := "typed-" + strings.ToLower(rand.Text()[:16])
	child, err := t.child()
	if err != nil {
		return 126, err
	}
	cache, err := os.UserCacheDir()
	if err != nil {
		return 126, err
	}
	state := filepath.Join(cache, "mycelium", "typed")
	if err := os.MkdirAll(state, 0o700); err != nil {
		return 126, err
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	t.start = -1
	if at, err := os.Stdin.Seek(0, io.SeekCurrent); err == nil {
		t.start = at
	}
	t.caller = &follow.Caller{Child: child, Before: t.caller, Input: t.fed(), Run: t.here, Away: t.away,
		Say: func(why string) { t.say("%s", why) },
		Print: func(o body.Out) {
			f := os.Stdout
			if o.FD == 2 {
				f = os.Stderr
			}
			if _, err := f.Write(o.Data); errors.Is(err, unix.EPIPE) {
				go t.caller.Signal(syscall.SIGPIPE) // as it would have met writing here
			}
		}}
	known, quiet := make(chan error, 1), make(chan bool)
	defer func() { stop(); <-quiet }()
	go func() {
		defer close(quiet)
		defer os.Remove(filepath.Join(state, id+".json"))
		err := follow.Serve(ctx, follow.Lend{Machine: id, Identity: id + ".json", State: state, Caller: t.caller, Report: func(ctx context.Context, b contract.Body) error {
			err := t.c.Call(ctx, "POST", "/api/bodies", b, nil)
			select {
			case known <- err:
			default:
			}
			return err
		}})
		select {
		case known <- err:
		default:
		}
	}()
	defer os.Remove(filepath.Join(state, id+".json"))
	if err := <-known; err != nil {
		return t.alone("the queue does not answer", err)
	}
	job, err := t.submit(ctx, id)
	if err != nil {
		return t.alone("no attached computer takes it", err)
	}
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGWINCH)
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE) // a write says so too
	defer func() { t.raw() }()
	ended, cancelled := t.watch(ctx, job)
	for {
		select {
		case s := <-sig:
			if s == syscall.SIGWINCH {
				if w, err := unix.IoctlGetWinsize(1, unix.TIOCGWINSZ); err == nil {
					t.caller.Resize(w)
				}
				continue
			}
			if !t.caller.Begun() && t.caller.Over() {
				t.cancel(job)
				return 128 + int(s.(syscall.Signal)), nil
			}
			if !t.shared(s) {
				t.caller.Signal(s.(syscall.Signal))
			}
		case e := <-t.caller.Done():
			t.raw()
			if e.Again == "" {
				switch {
				case !t.loud:
				case e.Machine != "":
					t.say("ran on %s", e.Machine)
				case runtime.GOOS == "darwin":
					t.say("ran here: no other computer can show it this Mac's files yet")
				}
				learn(follow.Kind(t.caller.Child), habit{Card: t.caller.Card(), Wide: t.wide.Load(), Stays: t.stays.Load()})
				t.caller.Told()
				return e.Code, nil
			}
			t.say("running it again here: %s", e.Again)
			if e.Again == body.UsesGPU {
				learn(follow.Kind(t.caller.Child), habit{Card: 1}) // how much it uses shows here
			}
			t.cancel(job)
			return t.again()
		case <-cancelled: // someone cancelled the job, and with it the command
			if t.caller.Over() {
				t.raw()
				t.say("cancelled")
				return 128 + int(syscall.SIGTERM), nil
			}
			t.caller.Signal(syscall.SIGTERM)
		case why := <-ended:
			if !t.caller.Over() {
				continue // it runs here, whatever became of its job
			}
			t.cancel(job)
			return t.alone("its job brought no result", errors.New(why))
		}
	}
}

// alone runs the command here, outside the queue.
func (t *typed) alone(what string, err error) (int, error) {
	t.raw()
	t.say("%s (%s), so it runs here, outside the queue", what, t.c.Redact(err.Error()))
	return 126, syscall.Exec(t.path, t.args, os.Environ())
}

// again starts over with a job that only this machine may take.
func (t *typed) again() (int, error) {
	if typed, eof := t.caller.Typed(); t.start >= 0 {
		_, _ = os.Stdin.Seek(t.start, io.SeekStart)
	} else if len(typed) > 0 {
		if !eof {
			return 125, errors.New("some of what was typed for it is used up, so it can't run again")
		}
		f, err := os.CreateTemp("", "")
		if err != nil {
			return 126, err
		}
		_ = os.Remove(f.Name())
		_, err = f.Write(typed)
		_, err2 := f.Seek(0, io.SeekStart)
		if err := errors.Join(err, err2, dup(int(f.Fd()), 0)); err != nil {
			return 126, err
		}
	}
	t.on = t.host
	return t.run()
}

func (t *typed) submit(ctx context.Context, id string) (string, error) {
	spec := contract.Spec{Name: filepath.Base(t.args[0]), Project: "default", AuthoringOrigin: "command", SubmissionKey: id,
		Run:     contract.RunSpec{Command: t.args},
		Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}},
		Targets: []contract.ExecutionTarget{{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "cpu"}},
		Typed:   &contract.Typed{Call: id, Machine: t.host}}
	if n := habits()[follow.Kind(t.caller.Child)].Card; n > 0 { // it used a GPU before, so it waits for room on one
		spec.Needs.Platform.Required, spec.Needs.MemoryGB, spec.Targets[0].Platform = []string{"cuda"}, float64(n)/(1<<30), "cuda"
	}
	if t.on != "" {
		spec.AllowedMachines = []string{t.on}
	}
	j, err := t.c.Submit(ctx, spec, "")
	return j.ID, err
}

func (t *typed) cancel(job string) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	_, _ = t.c.Cancel(ctx, job)
}

// watch tells why the command still waits, and when its job has ended or was
// cancelled.
func (t *typed) watch(ctx context.Context, job string) (<-chan string, <-chan bool) {
	ended, cancelled := make(chan string, 1), make(chan bool, 1)
	go func() {
		said := false
		for wait := 3 * time.Second; ; wait = 5 * time.Second {
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			j, err := t.c.Job(ctx, job, "")
			if err != nil {
				continue
			}
			if j.State == contract.StateCancelled {
				cancelled <- true
				return
			}
			if j.State.Terminal() {
				why := string(j.State)
				if j.Reason != "" {
					why += ": " + j.Reason
				}
				select {
				case <-ctx.Done():
				case <-time.After(3 * time.Second): // its result may still be on its way
					ended <- why
				}
				return
			}
			if h := j.Hold; h != nil && h.Code == contract.ReasonMachineSilent && h.Scope == t.host && !t.caller.Begun() {
				ended <- "the worker on this machine does not answer"
				return
			}
			if t.loud && !said && !t.caller.Begun() && j.Hold != nil && j.Hold.Reason != "" {
				said = true
				t.say("job %s waits: %s", job, j.Hold.Reason)
			}
		}
	}()
	return ended, cancelled
}

// child is the command with everything it has here.
func (t *typed) child() (body.Child, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return body.Child{}, err
	}
	umask := syscall.Umask(0)
	syscall.Umask(umask)
	c := body.Child{Path: t.path, Argv: t.args, Env: os.Environ(), Cwd: cwd, Umask: umask, UID: os.Getuid(), GID: os.Getgid(), Uname: follow.Uname()}
	c.Groups, _ = os.Getgroups()
	out, err1 := unix.IoctlGetWinsize(1, unix.TIOCGWINSZ)
	er, err2 := unix.IoctlGetWinsize(2, unix.TIOCGWINSZ)
	switch {
	case err1 == nil && err2 == nil && terminal(0):
		c.Term = out
	default:
		c.TTY = map[int]*unix.Winsize{}
		if err1 == nil {
			c.TTY[1] = out
		}
		if err2 == nil {
			c.TTY[2] = er
		}
		var a, b syscall.Stat_t
		c.Same = syscall.Fstat(1, &a) == nil && syscall.Fstat(2, &b) == nil && a.Dev == b.Dev && a.Ino == b.Ino
	}
	return c, nil
}

// shared says that the terminal sent s to the command as well.
func (t *typed) shared(s os.Signal) bool {
	if s != syscall.SIGINT && s != syscall.SIGQUIT || !t.caller.Here() {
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

// fed says whether anyone could give it input.
func (t *typed) fed() bool {
	var in, null syscall.Stat_t
	return syscall.Fstat(0, &in) == nil && (syscall.Stat("/dev/null", &null) != nil || in.Rdev != null.Rdev || in.Mode&syscall.S_IFMT != syscall.S_IFCHR)
}

// away gives what is typed here to the machine it runs on.
func (t *typed) away() {
	if !t.fed() {
		return
	}
	if t.caller.Child.Term != nil {
		if was, err := term.MakeRaw(0); err == nil {
			t.raw = func() { _ = term.Restore(0, was) }
		}
	}
	go func() {
		b := make([]byte, 32<<10)
		for {
			n, err := os.Stdin.Read(b)
			if n > 0 {
				t.caller.Type(b[:n])
			}
			if err != nil {
				t.caller.NoMore()
				return
			}
		}
	}()
}

// here runs the command on this machine, as if typed without myce.
func (t *typed) here(at func(ram uint64, cpu float64, card uint64)) (func(syscall.Signal), <-chan follow.Ended, error) {
	cmd := &exec.Cmd{Path: t.path, Args: t.args, Env: os.Environ(), Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr}
	kind := follow.Kind(t.caller.Child)
	known := habits()[kind]
	wide := known.Wide && !known.Stays && t.room()
	if wide {
		if exe, err := os.Executable(); err == nil {
			cmd.Path, cmd.Args = exe, append([]string{spreadName, kind, t.path}, t.args...)
			cmd.Env = append(cmd.Env, contract.EnvToken+"="+t.token)
		} else {
			wide = false
		}
	}
	if t.caller.Printed() {
		cmd.Stdout, cmd.Stderr = shown{t.caller, 1}, shown{t.caller, 2}
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	done, over := make(chan follow.Ended, 1), make(chan bool)
	var mu sync.Mutex
	seen := map[int]float64{}
	go func() {
		_ = cmd.Wait()
		close(over)
		mu.Lock()
		for p := range seen {
			if !wide && p != cmd.Process.Pid && syscall.Kill(p, 0) == nil {
				t.stays.Store(true)
			}
		}
		mu.Unlock()
		ws := cmd.ProcessState.Sys().(syscall.WaitStatus)
		e := follow.Ended{Code: ws.ExitStatus()}
		if ws.Signaled() {
			e.Code, e.Signal = 128+int(ws.Signal()), int(ws.Signal())
		}
		done <- e
	}()
	go func() {
		for wait := 200 * time.Millisecond; ; wait = min(2*wait, 2*time.Second) {
			select {
			case <-over:
				return
			case <-time.After(wait):
				ram, cpu, card, tree := uses(cmd.Process.Pid)
				busy := 0
				for p, c := range tree {
					if c > seen[p] {
						busy++
					}
					var st syscall.Stat_t
					if syscall.Stat(fmt.Sprintf("/proc/%d", p), &st) == nil && int(st.Uid) != os.Getuid() {
						t.stays.Store(true)
					}
				}
				if 4*busy >= 3*runtime.NumCPU() {
					t.wide.Store(true)
				}
				mu.Lock()
				seen = tree
				mu.Unlock()
				at(ram, cpu, card)
			}
		}
	}()
	return func(s syscall.Signal) {
		if !wide {
			_ = cmd.Process.Signal(s)
			return
		}
		for p, x := range follow.Processes() { // to the command, not to what spreads it
			if x.Up == cmd.Process.Pid {
				_ = syscall.Kill(p, s)
			}
		}
	}, done, nil
}

// room says whether another machine has cores now that no job wants.
func (t *typed) room() bool {
	if !spreads {
		return false
	}
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	var bs contract.Bodies
	return t.c.Call(ctx, "GET", "/api/bodies", nil, &bs) == nil && slices.ContainsFunc(bs.Bodies, takes)
}

// takes says that a body can run this machine's processes now.
func takes(b contract.Body) bool {
	return !b.Call && !b.Donor && b.OS == runtime.GOOS && b.Arch == runtime.GOARCH && b.Places > 0
}

// shown is where a command prints that has printed some of it before.
type shown struct {
	c  *follow.Caller
	fd uint32
}

func (s shown) Write(b []byte) (int, error) {
	s.c.Show(body.Out{FD: s.fd, Data: b})
	return len(b), nil
}

// habit is what running a command here has shown about its kind.
type habit struct {
	Card  uint64 `json:"card,omitempty"`  // GPU memory it used
	Wide  bool   `json:"wide,omitempty"`  // its processes filled this machine
	Stays bool   `json:"stays,omitempty"` // it gains privileges or leaves something running, which no traced program can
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
	now := habit{max(was.Card, h.Card), was.Wide || h.Wide, was.Stays || h.Stays}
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

// uses is what a process and all it started use: memory, processor time and
// the memory of an NVIDIA GPU. It also returns those processes.
func uses(root int) (ram uint64, cpu float64, card uint64, tree map[int]float64) {
	all := follow.Processes()
	kids := map[int][]int{}
	for p, x := range all {
		kids[x.Up] = append(kids[x.Up], p)
	}
	tree = map[int]float64{}
	var add func(int)
	add = func(p int) {
		ram, cpu, card = ram+all[p].RAM, cpu+all[p].CPU, card+all[p].Card
		tree[p] = all[p].CPU
		for _, k := range kids[p] {
			add(k)
		}
	}
	add(root)
	return
}
