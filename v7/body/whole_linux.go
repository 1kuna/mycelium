package body

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// A whole job's private world can be put away and woken in another guest. Its
// first process does both with CRIU, from inside, so every file has the one
// name it will also have there. Its output goes through pipes that belong to
// the guest: what was in them when it froze is read here, and it wakes with
// the next guest's pipes in their place.

const (
	kitDir   = "/dev/.myce" // the guest's own files, as the job's world sees them
	firstPID = 20000        // the job's process numbers start here, clear of the guest's own
	// Freeze is the signal that asks a whole job's world to put it away.
	Freeze = syscall.SIGPWR
)

type world struct {
	s      *Child
	group  *os.File // what the job runs in, if anything; this process stays outside, to say how it ended
	out    *json.Encoder
	mu     sync.Mutex
	root   int
	frozen bool
	waits  map[int]chan syscall.WaitStatus
	early  map[int]syscall.WaitStatus
}

// whole looks after the job's main process: signals go to it, orphans are
// reaped, and when it ends so does everything it left behind.
func whole(s *Child, spec []byte, group *os.File) {
	w := &world{s: s, group: group, out: json.NewEncoder(os.NewFile(4, "v")), waits: map[int]chan syscall.WaitStatus{}, early: map[int]syscall.WaitStatus{}}
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGUSR1, syscall.SIGUSR2, syscall.SIGQUIT, syscall.SIGPIPE, Freeze)
	if s.Freezer != "" {
		for from, at := range map[string]string{s.Freezer: "/criu", s.Images: "/img"} {
			must("freezer", os.MkdirAll(s.Root+kitDir+at, 0o700))
			must("freezer", unix.Mount(from, s.Root+kitDir+at, "", unix.MS_BIND, ""))
		}
	}
	must("root", pivot(s.Root))
	go w.reap()
	if s.Thaw != nil {
		must("wake", w.wake())
	} else {
		must("start", w.start(spec))
	}
	w.say(Ending{Up: true})
	for g := range sig {
		if g != Freeze {
			_ = syscall.Kill(-w.root, g.(syscall.Signal))
			continue
		}
		if why := w.freeze(); why != "" {
			w.say(Ending{Stays: why})
			continue
		}
		w.say(Ending{Frozen: &Frozen{Root: w.root, Pipes: pipes()}})
		os.Exit(0)
	}
}

func (w *world) say(e Ending) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.out.Encode(e)
}

// pivot makes root the real one: programs in a chroot can't make sandboxes of
// their own, nor be frozen.
func pivot(root string) error {
	return errors.Join(unix.Mount(root, root, "", unix.MS_BIND|unix.MS_REC, ""), os.Chdir(root), unix.PivotRoot(".", "."), unix.Unmount(".", unix.MNT_DETACH), os.Chdir("/"))
}

func pipes() (p [2]string) {
	for i, f := range []*os.File{os.Stdout, os.Stderr} {
		p[i], _ = os.Readlink(fmt.Sprintf("/proc/self/fd/%d", f.Fd()))
	}
	return
}

func (w *world) start(spec []byte) error {
	if err := lastPID(firstPID); err != nil {
		return err
	}
	null, err := os.Open("/dev/null")
	if err != nil {
		return err
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		return err
	}
	c := exec.Command("/proc/self/exe")
	c.Args, c.Env, c.Dir = []string{becomeName}, []string{}, "/"
	c.Stdin, c.Stdout, c.Stderr, c.ExtraFiles = null, os.Stdout, os.Stderr, []*os.File{pr}
	gs := make([]uint32, len(w.s.Groups))
	for i, g := range w.s.Groups {
		gs[i] = uint32(g)
	}
	// Its clocks are its own, so they can go on from where they stopped.
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Unshareflags: unix.CLONE_NEWTIME, Credential: &syscall.Credential{Uid: uint32(w.s.UID), Gid: uint32(w.s.GID), Groups: gs}}
	if w.group != nil {
		c.SysProcAttr.UseCgroupFD, c.SysProcAttr.CgroupFD = true, int(w.group.Fd())
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := c.Start(); err != nil {
		return err
	}
	null.Close()
	pr.Close()
	_, _ = pw.Write(spec)
	pw.Close()
	w.root = c.Process.Pid
	if ws, ok := w.early[w.root]; ok {
		w.ended(ws)
	}
	return nil
}

func lastPID(n int) error {
	return os.WriteFile("/proc/sys/kernel/ns_last_pid", []byte(strconv.Itoa(n)), 0)
}

func (w *world) reap() {
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, 0, nil)
		if err != nil {
			time.Sleep(time.Millisecond) // nothing to wait for between a job's start and its own
			continue
		}
		w.mu.Lock()
		if c := w.waits[pid]; c != nil {
			delete(w.waits, pid)
			c <- ws
		} else if pid == w.root && !w.frozen {
			w.ended(ws)
		} else {
			w.early[pid] = ws
		}
		w.mu.Unlock()
	}
}

func (w *world) ended(ws syscall.WaitStatus) {
	e := Ending{Code: ws.ExitStatus(), Over: true}
	if ws.Signaled() {
		e.Code, e.Signal = 128+int(ws.Signal()), int(ws.Signal())
	}
	must("verdict", w.out.Encode(e))
	os.Exit(0)
}

// criu runs the freezer and returns "" or what it had to say.
func (w *world) criu(action string, files []*os.File, more ...string) string {
	r, pw, err := os.Pipe()
	if err != nil {
		return err.Error()
	}
	defer r.Close()
	c := kitDir + "/criu/"
	// Only its fullest log (-v4) names the signal that kept it from a freeze.
	argv := append([]string{c + "ld-linux-aarch64.so.1", "--library-path", c, c + "criu", action, "-D", kitDir + "/img", "-o", action + ".log", "-v4",
		"--shell-job", "--tcp-established", "--file-locks", "--link-remap", "--ghost-limit", "1G", "--manage-cgroups=ignore"}, more...)
	attr := &os.ProcAttr{Dir: "/", Files: append([]*os.File{nil, nil, nil}, files...)}
	if w.group != nil && action == "restore" { // what it wakes stays where it is itself
		attr.Sys = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(w.group.Fd())}
	}
	attr.Files[1], attr.Files[2] = pw, pw
	w.mu.Lock()
	p, err := os.StartProcess(argv[0], argv, attr)
	pw.Close()
	if err != nil {
		w.mu.Unlock()
		return err.Error()
	}
	done := make(chan syscall.WaitStatus, 1)
	if ws, ok := w.early[p.Pid]; ok {
		done <- ws
	} else {
		w.waits[p.Pid] = done
	}
	w.mu.Unlock()
	ws := <-done
	defer os.Remove("/run/criu.kdat") // its own note about this kernel
	if ws.ExitStatus() == 0 {
		return ""
	}
	_ = r.SetReadDeadline(time.Now().Add(time.Second))
	said, _ := io.ReadAll(r)
	log, _ := os.ReadFile(kitDir + "/img/" + action + ".log")
	return "status " + strconv.Itoa(ws.ExitStatus()) + "\n" + string(said) + string(log)
}

func (w *world) wake() error {
	w.root = w.s.Thaw.Root
	more := []string{"-d"}
	for i, p := range w.s.Thaw.Pipes {
		if i == 0 || p != w.s.Thaw.Pipes[0] {
			more = append(more, "--inherit-fd", fmt.Sprintf("fd[%d]:%s", 3+i, p))
		}
	}
	if log := w.criu("restore", []*os.File{os.Stdout, os.Stderr}, more...); log != "" {
		fmt.Println(log[max(0, len(log)-1500):])
		return errors.New("the saved program did not come back: " + reason(log))
	}
	clear(kitDir + "/img")
	top := w.root
	for _, p := range processes() {
		top = max(top, p)
	}
	return lastPID(top)
}

func clear(dir string) {
	es, _ := os.ReadDir(dir)
	for _, e := range es {
		_ = os.RemoveAll(dir + "/" + e.Name())
	}
}

func processes() (ps []int) {
	es, _ := os.ReadDir("/proc")
	for _, e := range es {
		if n, err := strconv.Atoi(e.Name()); err == nil && n >= firstPID {
			ps = append(ps, n)
		}
	}
	return ps
}

// freeze writes the job's memory to the images folder and ends it. If it
// can't, the job runs on as before and the answer says why.
func (w *world) freeze() string {
	if w.s.Freezer == "" {
		return "this machine has nothing to freeze it with"
	}
	w.mu.Lock()
	w.frozen = true
	w.mu.Unlock()
	why := w.dump()
	if why == "" {
		return ""
	}
	clear(kitDir + "/img")
	w.mu.Lock()
	defer w.mu.Unlock()
	w.frozen = false
	if ws, ok := w.early[w.root]; ok { // it ended by itself meanwhile
		w.ended(ws)
	}
	return why
}

func (w *world) dump() string {
	for _, p := range processes() {
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p))
		s := strings.Fields(string(b[strings.LastIndex(string(b), ")")+1:]))
		if p != w.root && len(s) > 1 && s[0] != "Z" && s[1] == "1" {
			c, _ := os.ReadFile(fmt.Sprintf("/proc/%d/comm", p))
			return "it left a background process running (" + strings.TrimSpace(string(c)) + ")"
		}
	}
	// A signal can reach a process just as the freezer steps in. The freezer
	// then gives up and lets everything run on, so it can simply try again.
	var log string
	for range 3 {
		if log = w.criu("dump", nil, "-t", strconv.Itoa(w.root)); log == "" {
			return ""
		}
		clear(kitDir + "/img")
		if !strings.Contains(log, "task interruption") {
			break
		}
	}
	return reason(log)
}

var criuError = regexp.MustCompile(`(?m)^.*Error \([^)]*\): (.*)$`)

// reason turns CRIU's log into one line someone can act on.
func reason(log string) string {
	switch {
	case strings.Contains(log, "io_uring"):
		return "it uses io_uring, which can't be frozen"
	case strings.Contains(log, "send_fds failed"):
		return "it holds a kind of file that can't be frozen (often io_uring)"
	}
	if _, l, ok := strings.Cut(log, "** delivering "); ok {
		l, _, _ = strings.Cut(l, "\n")
		return "it was interrupted each time it was being frozen (" + l + ")"
	}
	for _, m := range criuError.FindAllStringSubmatch(log, -1) {
		if !strings.Contains(m[1], "binfmt_misc") && !strings.HasPrefix(m[1], "tun:") { // it only looks for these
			return "it can't be frozen: " + strings.TrimSpace(m[1])
		}
	}
	return "it can't be frozen"
}
