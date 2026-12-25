package body

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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
	firstPID = 20000        // the job's process numbers start here, clear of those the freezer needs to wake it
	// Freeze is the signal that asks a whole job's world to put it away.
	Freeze = syscall.SIGPWR
	// Copy asks for a copy of it, which leaves it held still, and Go lets it go on.
	Copy = syscall.SIGIO
	Go   = syscall.SIGCONT
)

type world struct {
	s      *Child
	group  *os.File // what the job runs in, if anything; this process stays outside, to say how it ended
	out    *json.Encoder
	saying sync.Mutex
	net    *wire
	mu     sync.Mutex
	root   int
	frozen bool
	waits  map[int]chan syscall.WaitStatus
	early  map[int]syscall.WaitStatus
	writes *writes
	busy   *os.File // when the freezer last worked in the job's place, for whoever hears what the job does
	images int      // copies so far, each with only what the one before lacks
}

// whole looks after the job's main process: signals go to it, orphans are
// reaped, and when it ends so does everything it left behind.
func whole(s *Child, spec []byte, group *os.File, net *wire) {
	w := &world{s: s, group: group, net: net, out: json.NewEncoder(os.NewFile(4, "v")), busy: os.NewFile(5, "busy"), waits: map[int]chan syscall.WaitStatus{}, early: map[int]syscall.WaitStatus{}}
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGUSR1, syscall.SIGUSR2, syscall.SIGQUIT, syscall.SIGPIPE, Freeze, Copy, Go)
	if s.Freezer != "" {
		for from, at := range map[string]string{s.Freezer: "/criu", s.Images: "/img"} {
			must("freezer", os.MkdirAll(s.Root+kitDir+at, 0o700))
			must("freezer", unix.Mount(from, s.Root+kitDir+at, "", unix.MS_BIND, ""))
		}
		must("freezer", os.MkdirAll(s.Root+kitDir+"/group", 0o700))
		must("freezer", unix.Mount(s.Group, s.Root+kitDir+"/group", "", unix.MS_BIND, ""))
		var err error
		w.writes, err = track()
		must("freezer", err)
	}
	must("root", pivot(s.Root))
	go w.reap()
	if s.Thaw != nil {
		must("wake", w.wake())
	} else {
		must("start", w.start(spec))
	}
	w.say(Ending{Up: true})
	go net.watch(w.say)
	for g := range sig {
		switch g {
		case Go:
			if w.s.Freezer != "" {
				must("go on", w.release())
			}
		case Copy:
			why := w.freeze("--leave-running")
			w.say(Ending{NoCopy: why, Held: w.is(why)})
		case Freeze:
			why := w.freeze()
			w.say(Ending{Stays: why, Frozen: w.is(why)})
			if why == "" {
				os.Exit(0)
			}
		default:
			_ = syscall.Kill(-w.root, g.(syscall.Signal))
		}
	}
}

// is what the job was when it was put away or copied, if it was.
func (w *world) is(why string) *Frozen {
	if why != "" {
		return nil
	}
	w.net.seen(w.say)
	return &Frozen{Root: w.root, Pipes: pipes(), Image: w.images}
}

func (w *world) say(e Ending) {
	w.saying.Lock()
	defer w.saying.Unlock()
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
	w.net.seen(w.say)
	if why := left("/proc"); why != "" {
		w.say(Ending{Reach: why})
	}
	w.saying.Lock()
	must("verdict", w.out.Encode(e))
	os.Exit(0)
}

// criu runs the freezer and returns "" or what it had to say.
func (w *world) criu(action string, n int, files []*os.File, more ...string) string {
	r, pw, err := os.Pipe()
	if err != nil {
		return err.Error()
	}
	defer r.Close()
	c := kitDir + "/criu/"
	// Only its fullest log (-v4) names the signal that kept it from a freeze.
	argv := append([]string{c + "ld-linux-aarch64.so.1", "--library-path", c, c + "criu", action, "-D", image(n), "-o", action + ".log", "-v4",
		"--shell-job", "--tcp-established", "--network-lock", "skip", // both ends of what it has open are in here, and stand still
		"--file-locks", "--link-remap", "--ghost-limit", "1G", "--manage-cgroups=ignore"}, more...)
	attr := &os.ProcAttr{Dir: "/", Files: append([]*os.File{nil, nil, nil}, files...)}
	if w.group != nil && action == "restore" { // what it wakes stays where it is itself
		attr.Sys = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(w.group.Fd())}
	}
	attr.Files[1], attr.Files[2] = pw, pw
	attr.Env = append(os.Environ(), "CRIU_TRACK_FD=3") // what a dump finds there
	w.mu.Lock()
	w.net.mu.Lock()
	p, err := os.StartProcess(argv[0], argv, attr)
	if err == nil {
		w.net.freezers[p.Pid] = true
	}
	w.net.mu.Unlock()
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
	log, _ := os.ReadFile(image(n) + "/" + action + ".log")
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
	if log := w.criu("restore", w.s.Thaw.Image, []*os.File{os.Stdout, os.Stderr}, more...); log != "" {
		fmt.Println(log[max(0, len(log)-1500):])
		return errors.New("the saved program did not come back: " + reason(log))
	}
	clear(kitDir + "/img")
	top := w.root
	ps, err := processes()
	if err != nil {
		return err
	}
	for _, p := range ps {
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

// processes are all of the job's. The kernel keeps them in its group whatever
// their numbers are, which start again near 300 when they run out.
func processes() (ps []int, err error) {
	b, err := os.ReadFile(kitDir + "/group/cgroup.procs")
	for f := range strings.FieldsSeq(string(b)) {
		if n, err := strconv.Atoi(f); err == nil {
			ps = append(ps, n)
		}
	}
	return ps, err
}

// freeze writes the job's memory to the images folder and ends it, or with
// --leave-running leaves it held still. If it can't, the job runs on as before
// and the answer says why.
func (w *world) freeze(more ...string) string {
	if w.s.Freezer == "" {
		return "this machine has nothing to freeze it with"
	}
	w.mu.Lock()
	w.frozen = len(more) == 0
	w.mu.Unlock()
	why := w.dump(more)
	if why == "" {
		return ""
	}
	w.whole()
	must("go on", w.release())
	w.mu.Lock()
	defer w.mu.Unlock()
	w.frozen = false
	if ws, ok := w.early[w.root]; ok { // it ended by itself meanwhile
		w.ended(ws)
	}
	return why
}

// whole makes the next copy one that needs no other.
func (w *world) whole() {
	w.writes.forget()
	clear(kitDir + "/img")
	w.images = 0
}

// release lets the job go on after the freezer.
func (w *world) release() error {
	at := tick()
	_, _ = w.busy.WriteAt(binary.NativeEndian.AppendUint64(nil, uint64(at)), 8)
	return hold(kitDir+"/group", false)
}

// tick waits for the kernel's clock to go on and returns the millisecond before
// that: all that happened until now is no later, and what follows is.
func tick() int64 {
	for at := millis(); ; time.Sleep(500 * time.Microsecond) {
		if millis() > at {
			return at
		}
	}
}

func millis() int64 {
	var t unix.Timespec
	_ = unix.ClockGettime(unix.CLOCK_REALTIME_COARSE, &t)
	return t.Nano() / 1e6
}

func (w *world) dump(more []string) string {
	if err := hold(kitDir+"/group", true); err != nil {
		return err.Error()
	}
	// From here until release it is the freezer that calls the kernel from
	// inside the job's processes.
	_, _ = w.busy.WriteAt(binary.NativeEndian.AppendUint64(binary.NativeEndian.AppendUint64(nil, uint64(tick())), math.MaxInt64), 0)
	ps, err := processes()
	if err != nil {
		return "what it runs can't be told: " + err.Error()
	}
	for _, p := range ps {
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p))
		s := strings.Fields(string(b[strings.LastIndex(string(b), ")")+1:]))
		if p != w.root && len(s) > 1 && s[0] != "Z" && s[1] == "1" {
			c, _ := os.ReadFile(fmt.Sprintf("/proc/%d/comm", p))
			return "it left a background process running (" + strings.TrimSpace(string(c)) + ")"
		}
	}
	var log string
	for range 2 { // what went wrong may lie in the copies before
		args := append([]string{"-t", strconv.Itoa(w.root), "--track-mem", "--auto-dedup", "--freeze-cgroup", kitDir + "/group"}, more...)
		if w.images > 0 {
			args = append(args, "--prev-images-dir", "../"+strconv.Itoa(w.images))
		}
		if err := os.MkdirAll(image(w.images+1), 0o700); err != nil {
			return err.Error()
		}
		written := make(chan struct{})
		go sendOut(image(w.images+1), written)
		log = w.criu("dump", w.images+1, []*os.File{w.writes.theirs}, args...)
		close(written)
		if log == "" {
			w.images++
			return ""
		}
		if w.images == 0 {
			break
		}
		w.whole()
	}
	return reason(log)
}

// sendOut has what a copy writes go to the disk at once and leave the guest's
// memory, until done. A machine can't have back what its guest once filled.
func sendOut(dir string, done chan struct{}) {
	type file struct {
		*os.File
		out, gone int64
	}
	files := map[string]*file{}
	for {
		es, _ := os.ReadDir(dir)
		for _, e := range es {
			f := files[e.Name()]
			if f == nil && strings.HasPrefix(e.Name(), "pages-") {
				if o, err := os.Open(dir + "/" + e.Name()); err == nil {
					defer o.Close()
					f = &file{File: o}
					files[e.Name()] = f
				}
			}
			if f == nil {
				continue
			}
			st, err := f.Stat()
			if err != nil || st.Size()-f.out < 4<<20 {
				continue
			}
			fd, end := int(f.Fd()), st.Size()&^4095
			_ = unix.SyncFileRange(fd, f.out, end-f.out, unix.SYNC_FILE_RANGE_WRITE)
			_ = unix.SyncFileRange(fd, f.gone, f.out-f.gone, unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)
			_ = unix.Fadvise(fd, f.gone, f.out-f.gone, unix.FADV_DONTNEED)
			f.gone, f.out = f.out, end
		}
		select {
		case <-done:
			return
		case <-time.After(time.Millisecond):
		}
	}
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
