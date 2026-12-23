package carry

import (
	"errors"
	"fmt"
	"io"
	"net/rpc"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"

	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"encoding/gob"

	"golang.org/x/sys/unix"
)

// The guest is a kernel and this program. Its first process keeps home's files in view and
// talks to the host. The command lives in a world of its own, whose first process (inside)
// starts it, freezes it and brings it back.

const (
	diskDir   = "/c"
	viewDir   = "/v"
	rootDir   = "/m"
	hiddenDir = "/dev/.myce" // the guest's own files, as the command's world sees them
	firstPID  = 20000        // the command's process numbers start here, clear of the guest's own
	hostPort  = 6000
	poweroff  = unix.LINUX_REBOOT_CMD_POWER_OFF
)

// Guest runs the guest and never returns, if this process is one.
func Guest() {
	switch {
	case os.Getpid() == 1 && os.Args[0] == "/init" && len(os.Args) == 2 && os.Args[1] == "carry":
		if err := guest(); err != nil {
			fmt.Println("guest:", err)
		}
		unix.Sync()
		unix.Reboot(poweroff)
		select {}
	case len(os.Args) == 2 && os.Args[1] == "carry-inside" && os.Getpid() == 1:
		inside()
	}
}

func dialHost() (*rpc.Client, error) {
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	if err := unix.Connect(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_HOST, Port: hostPort}); err != nil {
		unix.Close(fd)
		return nil, err
	}
	return rpc.NewClient(os.NewFile(uintptr(fd), "host")), nil
}

type fsys struct{ from, at, kind, opt string }

func mountAll(ms []fsys) error {
	for _, m := range ms {
		if err := os.MkdirAll(m.at, 0o755); err != nil {
			return err
		}
		if err := unix.Mount(m.from, m.at, m.kind, unix.MS_NOATIME, m.opt); err != nil && !(m.kind == "devtmpfs" && err == unix.EBUSY) {
			return fmt.Errorf("mount %s: %w", m.at, err)
		}
	}
	return nil
}

// reroot puts a mount over the kernel's first root, which pivot_root refuses to leave.
func reroot() error {
	return errors.Join(os.MkdirAll("/r", 0o755), unix.Mount("/", "/r", "", unix.MS_BIND, ""), os.Chdir("/r"),
		unix.Mount(".", "/", "", unix.MS_MOVE, ""), unix.Chroot("."), os.Chdir("/"))
}

func guest() (err error) {
	if err := reroot(); err != nil {
		return err
	}
	if err := mountAll([]fsys{{"proc", "/proc", "proc", ""}, {"sys", "/sys", "sysfs", ""}, {"dev", "/dev", "devtmpfs", ""},
		{"pts", "/dev/pts", "devpts", "newinstance,ptmxmode=0666,mode=0620"}, {"/dev/vda", diskDir, "ext4", ""}}); err != nil {
		return err
	}
	os.Remove("/dev/ptmx")
	os.Symlink("pts/ptmx", "/dev/ptmx")
	os.Symlink("/proc/self/fd", "/dev/fd")
	for i, n := range []string{"stdin", "stdout", "stderr"} {
		os.Symlink(fmt.Sprintf("/proc/self/fd/%d", i), "/dev/"+n)
	}
	unix.Setrlimit(unix.RLIMIT_NOFILE, &unix.Rlimit{Cur: 1 << 20, Max: 1 << 20})
	os.WriteFile("/proc/sys/vm/overcommit_memory", []byte("1"), 0)

	control, files := &link{dial: dialHost}, &link{dial: dialHost}
	tell := func(s State) { control.Call("Host.Tell", s, new(int)) }
	defer func() {
		if err != nil {
			tell(State{Kind: "done", Code: 125, Text: "the guest: " + err.Error()})
		}
	}()
	var b Boot
	if err := control.Call("Host.Boot", 0, &b); err != nil {
		return err
	}
	now := unix.NsecToTimeval(b.Now)
	unix.Settimeofday(&now)

	for _, d := range []string{"upper", "work", "shm", "io", "img"} {
		if err := os.MkdirAll(filepath.Join(diskDir, d), 0o755); err != nil {
			return err
		}
	}
	os.Chmod(diskDir+"/shm", 0o1777)
	os.MkdirAll(viewDir, 0o755)
	os.MkdirAll(rootDir, 0o755)
	v := &view{home: files, keep: diskDir, say: func(s string) { tell(State{Kind: "say", Text: s}) }, dirs: map[string]*Listing{}, busy: map[string]*sync.Mutex{}}
	srv, err := v.mount(viewDir)
	if err != nil {
		return fmt.Errorf("home's files: %w", err)
	}
	if err := mountAll([]fsys{{"overlay", rootDir, "overlay",
		"lowerdir=" + viewDir + ",upperdir=/c/upper,workdir=/c/work,redirect_dir=off,index=off,metacopy=off,xino=off"}}); err != nil {
		return err
	}
	for _, d := range []string{"/dev/shm", hiddenDir + "/criu", hiddenDir + "/io", hiddenDir + "/img"} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	for from, at := range map[string]string{diskDir + "/shm": "/dev/shm", "/criu": hiddenDir + "/criu", diskDir + "/io": hiddenDir + "/io", diskDir + "/img": hiddenDir + "/img"} {
		if err := unix.Mount(from, at, "", unix.MS_BIND, ""); err != nil {
			return fmt.Errorf("bind %s: %w", at, err)
		}
	}

	// The command's world.
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	ours, theirs := os.NewFile(uintptr(pair[0]), "inside"), os.NewFile(uintptr(pair[1]), "guest")
	in := exec.Command("/proc/self/exe", "carry-inside")
	in.Stdout, in.Stderr, in.ExtraFiles = os.Stdout, os.Stderr, []*os.File{theirs}
	in.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWPID | unix.CLONE_NEWNS | unix.CLONE_NEWUTS | unix.CLONE_NEWIPC | unix.CLONE_NEWNET}
	if err := in.Start(); err != nil {
		return err
	}
	theirs.Close()
	orders := gob.NewEncoder(ours)
	if err := orders.Encode(b); err != nil {
		return err
	}
	news := make(chan State)
	go func() {
		d := gob.NewDecoder(ours)
		for {
			var s State
			if err := d.Decode(&s); err != nil {
				news <- State{Kind: "done", Code: 125, Text: "the command's world ended: " + err.Error()}
				return
			}
			news <- s
		}
	}()
	go func() {
		for {
			var freeze bool
			if control2 := (&link{dial: dialHost}); control2.Call("Host.Order", 0, &freeze) == nil && freeze {
				orders.Encode("freeze")
			}
		}
	}()
	out := newTail(files)
	defer out.flush()
	var end State
	for end.Kind == "" {
		s := <-news
		switch s.Kind {
		case "exit", "frozen", "done":
			end = s
		default:
			tell(s)
		}
	}
	if err := out.flush(); err != nil {
		return err
	}
	if end.Kind == "exit" {
		e := End{Run: strconv.FormatInt(b.Now, 36), Code: end.Code, Why: end.Text}
		if e.Why == "" {
			if e.Writes, err = harvest(diskDir+"/upper", e.Run, files); err != nil {
				e.Why = err.Error()
			}
		}
		if err := files.Call("Host.Finish", e, new(int)); err != nil {
			return fmt.Errorf("home did not take the result: %w", err)
		}
		end = State{Kind: "done"} // home has the command's own code
	}
	in.Process.Kill()
	in.Wait()
	for _, d := range []string{rootDir, "/dev/shm", hiddenDir + "/io", hiddenDir + "/img"} {
		if err := unix.Unmount(d, 0); err != nil && end.Kind == "frozen" {
			return fmt.Errorf("unmount %s: %w", d, err)
		}
	}
	srv.Unmount()
	unix.Sync()
	if err := unix.Unmount(diskDir, 0); err != nil && end.Kind == "frozen" {
		return fmt.Errorf("close the disk: %w", err)
	}
	tell(end)
	return nil
}

// harvest sends home what the command changed.
func harvest(upper, run string, home *link) (ws []Write, err error) {
	b := make([]byte, chunk)
	err = filepath.WalkDir(upper, func(p string, d os.DirEntry, err error) error {
		if err != nil || p == upper {
			return err
		}
		var s unix.Stat_t
		if err := unix.Lstat(p, &s); err != nil {
			return err
		}
		if strings.HasPrefix(strings.TrimPrefix(p, upper), "/run/criu.kdat") {
			return nil // CRIU's own note about this kernel
		}
		w := Write{Path: strings.TrimPrefix(p, upper), Mode: s.Mode, UID: s.Uid, GID: s.Gid, Mtime: s.Mtim.Nano()}
		switch s.Mode & unix.S_IFMT {
		case unix.S_IFCHR:
			if s.Rdev != 0 {
				return fmt.Errorf("it made a device, %s", w.Path)
			}
			w.Kind = 'x'
		case unix.S_IFDIR:
			w.Kind = 'd'
			o := make([]byte, 8)
			if n, _ := unix.Lgetxattr(p, "trusted.overlay.opaque", o); n > 0 && o[0] == 'y' {
				w.Kind = 'o'
			}
		case unix.S_IFLNK:
			w.Kind = 'l'
			w.Link, err = os.Readlink(p)
		case unix.S_IFREG:
			w.Kind, w.Size = 'f', s.Size
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			defer f.Close()
			for off := int64(0); off < s.Size; {
				n, err := f.ReadAt(b, off)
				if err != nil && !errors.Is(err, io.EOF) || n == 0 {
					return errors.Join(err, errors.New("short read of "+w.Path))
				}
				if err := home.Call("Host.Put", PutReq{Run: run, Path: w.Path, Off: off, Data: b[:n]}, new(int)); err != nil {
					return err
				}
				off += int64(n)
			}
		case unix.S_IFSOCK:
			return nil
		default:
			return fmt.Errorf("it made something that can't be sent home, %s", w.Path)
		}
		ws = append(ws, w)
		return err
	})
	return ws, err
}

// tail sends the command's output home as it appears. Its place in each file is home's to
// remember, so after a move nothing is shown twice and nothing is missed.
type tail struct {
	home *link
	at   [3]int64
	want chan chan error
}

func newTail(home *link) *tail {
	t := &tail{home: home, want: make(chan chan error)}
	go func() {
		for {
			var done chan error
			select {
			case done = <-t.want:
			case <-time.After(100 * time.Millisecond):
			}
			err := t.send()
			if done != nil {
				done <- err
			}
		}
	}()
	return t
}

func (t *tail) flush() error { c := make(chan error); t.want <- c; return <-c }

func (t *tail) send() error {
	b := make([]byte, 256<<10)
	for fd := 1; fd <= 2; fd++ {
		f, err := os.Open(fmt.Sprintf("%s/io/%d", diskDir, fd))
		if err != nil {
			continue
		}
		for {
			n, _ := f.ReadAt(b, t.at[fd])
			if n == 0 {
				break
			}
			if err := t.home.Call("Host.Out", OutReq{FD: fd, Off: t.at[fd], Data: b[:n]}, new(int)); err != nil {
				f.Close()
				return err
			}
			t.at[fd] += int64(n)
		}
		f.Close()
	}
	return nil
}

// --- the command's world ---

type world struct {
	boot   Boot
	news   *gob.Encoder
	root   int
	frozen bool
	starts sync.Mutex
	waits  map[int]chan syscall.WaitStatus
	early  map[int]syscall.WaitStatus
}

func inside() {
	link := os.NewFile(3, "guest")
	unix.CloseRange(3, 1<<30, unix.CLOSE_RANGE_CLOEXEC) // the command gets only what it had at home
	w := &world{news: gob.NewEncoder(link), waits: map[int]chan syscall.WaitStatus{}, early: map[int]syscall.WaitStatus{}}
	d := gob.NewDecoder(link)
	fail := func(what string, err error) {
		w.news.Encode(State{Kind: "done", Code: 125, Text: "the guest: " + what + ": " + err.Error()})
		select {}
	}
	if err := d.Decode(&w.boot); err != nil {
		os.Exit(1)
	}
	if err := w.enter(); err != nil {
		fail("the command's world", err)
	}
	go w.reap()
	if err := w.begin(); err != nil {
		fail("start", err)
	}
	w.news.Encode(State{Kind: "up"})
	go w.watchNetwork()
	for {
		var order string
		if err := d.Decode(&order); err != nil {
			os.Exit(1)
		}
		if why := w.freeze(); why != "" {
			w.news.Encode(State{Kind: "stays", Text: why})
			continue
		}
		w.news.Encode(State{Kind: "frozen"})
		select {}
	}
}

// enter makes home's view the whole world, so that a frozen process names every file by the
// path it will have on the next computer.
func (w *world) enter() error {
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return err
	}
	if err := unix.Mount(rootDir, rootDir, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	for _, m := range [][2]string{{"/dev", rootDir + "/dev"}, {"/sys", rootDir + "/sys"}} {
		if err := unix.Mount(m[0], m[1], "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
			return fmt.Errorf("%s: %w", m[1], err)
		}
	}
	if err := unix.Mount("proc", rootDir+"/proc", "proc", 0, ""); err != nil {
		return err
	}
	if err := os.Chdir(rootDir); err != nil {
		return err
	}
	if err := unix.PivotRoot(".", "."); err != nil {
		return fmt.Errorf("pivot: %w", err)
	}
	if err := unix.Unmount(".", unix.MNT_DETACH); err != nil {
		return err
	}
	if err := os.Chdir("/"); err != nil {
		return err
	}
	unix.Sethostname([]byte(w.boot.Hostname))
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	r, _ := unix.NewIfreq("lo")
	r.SetUint16(unix.IFF_UP | unix.IFF_RUNNING)
	return unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, r)
}

func (w *world) reap() {
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, 0, nil)
		if err != nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		w.starts.Lock()
		if c := w.waits[pid]; c != nil {
			delete(w.waits, pid)
			c <- ws
		} else if pid == w.root && !w.frozen {
			w.exited(ws)
		} else {
			w.early[pid] = ws
		}
		w.starts.Unlock()
	}
}

func (w *world) exited(ws syscall.WaitStatus) {
	s := State{Kind: "exit", Code: ws.ExitStatus(), Text: network()}
	if ws.Signaled() {
		s.Code = 128 + int(ws.Signal())
	}
	w.news.Encode(s)
}

// run starts one of the guest's own programs and returns its exit code and output.
func (w *world) run(argv ...string) (int, string) {
	r, pw, err := os.Pipe()
	if err != nil {
		return -1, err.Error()
	}
	defer r.Close()
	w.starts.Lock()
	p, err := os.StartProcess(argv[0], argv, &os.ProcAttr{Dir: "/", Files: []*os.File{nil, pw, pw}})
	pw.Close()
	if err != nil {
		w.starts.Unlock()
		return -1, err.Error()
	}
	c := make(chan syscall.WaitStatus, 1)
	w.waits[p.Pid] = c
	w.starts.Unlock()
	ws := <-c
	r.SetReadDeadline(time.Now().Add(time.Second)) // a restored command can't hold this open: it has its own files
	b, _ := io.ReadAll(r)
	return ws.ExitStatus(), string(b)
}

func (w *world) criu(action string, more ...string) (int, string) {
	c := hiddenDir + "/criu/"
	argv := append([]string{c + "ld-linux-aarch64.so.1", "--library-path", c, c + "criu", action,
		"-D", hiddenDir + "/img", "-o", action + ".log", "-v3", "--shell-job", "--tcp-established", "--file-locks", "--link-remap", "--ghost-limit", "1G"}, more...)
	code, out := w.run(argv...)
	if code == 0 {
		return 0, ""
	}
	b, _ := os.ReadFile(hiddenDir + "/img/" + action + ".log")
	return code, out + string(b)
}

func (w *world) begin() error {
	b := &w.boot
	pidFile := hiddenDir + "/io/pid"
	if b.Resume {
		s, err := os.ReadFile(pidFile)
		if err != nil {
			return err
		}
		if w.root, err = strconv.Atoi(string(s)); err != nil {
			return err
		}
		if code, log := w.criu("restore", "-d"); code != 0 {
			fmt.Println(log)
			return errors.New("the saved program did not come back: " + reason(log))
		}
		es, _ := os.ReadDir(hiddenDir + "/img")
		for _, e := range es {
			os.RemoveAll(hiddenDir + "/img/" + e.Name())
		}
		top := w.root
		for _, p := range processes() {
			top = max(top, p)
		}
		return os.WriteFile("/proc/sys/kernel/ns_last_pid", []byte(strconv.Itoa(top)), 0)
	}
	if err := os.WriteFile("/proc/sys/kernel/ns_last_pid", []byte(strconv.Itoa(firstPID)), 0); err != nil {
		return err
	}
	open := func(fd int) (*os.File, error) {
		return os.OpenFile(fmt.Sprintf("%s/io/%d", hiddenDir, fd), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o666)
	}
	null, err := os.Open("/dev/null")
	if err != nil {
		return err
	}
	o1, err := open(1)
	if err != nil {
		return err
	}
	o2 := o1
	if !b.Same {
		if o2, err = open(2); err != nil {
			return err
		}
	}
	gs := make([]uint32, len(b.Groups))
	for i, g := range b.Groups {
		gs[i] = uint32(g)
	}
	w.starts.Lock()
	defer w.starts.Unlock()
	syscall.Umask(b.Umask)
	p, err := os.StartProcess(b.Path, b.Argv, &os.ProcAttr{Dir: b.Cwd, Env: b.Env, Files: []*os.File{null, o1, o2},
		Sys: &syscall.SysProcAttr{Setsid: true, Unshareflags: unix.CLONE_NEWTIME, Credential: &syscall.Credential{Uid: uint32(b.UID), Gid: uint32(b.GID), Groups: gs}}})
	syscall.Umask(0o22)
	if err != nil {
		return err
	}
	null.Close()
	o1.Close()
	if o2 != o1 {
		o2.Close()
	}
	w.root = p.Pid
	if err := os.WriteFile(pidFile, []byte(strconv.Itoa(p.Pid)), 0o600); err != nil {
		return err
	}
	if ws, ok := w.early[p.Pid]; ok {
		w.exited(ws)
	}
	return nil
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

// freeze writes the command's memory to the disk and ends it. If it can't, the command runs
// on as before and the answer says why.
func (w *world) freeze() string {
	w.starts.Lock()
	w.frozen = true
	w.starts.Unlock()
	stay := func(why string) string {
		w.starts.Lock()
		w.frozen = false
		if ws, ok := w.early[w.root]; ok { // it ended by itself meanwhile
			w.exited(ws)
		}
		w.starts.Unlock()
		return why
	}
	for _, p := range processes() {
		if s := strings.Fields(after(fmt.Sprintf("/proc/%d/stat", p), ")")); p != w.root && len(s) > 1 && s[0] != "Z" && s[1] == "1" {
			c, _ := os.ReadFile(fmt.Sprintf("/proc/%d/comm", p))
			return stay("it left a background process running (" + strings.TrimSpace(string(c)) + ")")
		}
	}
	code, log := w.criu("dump", "-t", strconv.Itoa(w.root))
	if code != 0 {
		return stay(reason(log))
	}
	return ""
}

func after(file, cut string) string {
	b, _ := os.ReadFile(file)
	return string(b[strings.LastIndex(string(b), cut)+1:])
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
	for _, m := range criuError.FindAllStringSubmatch(log, -1) {
		if !strings.Contains(m[1], "binfmt_misc") {
			return "it can't be frozen: " + strings.TrimSpace(m[1])
		}
	}
	return "it can't be frozen"
}

// network says whether the command tried to reach something outside its own world. It got
// no answer, which it would have had at home, so nothing it did can be trusted.
func network() string {
	t, _ := os.ReadFile("/proc/net/snmp")
	n := map[string]int{}
	lines := strings.Split(string(t), "\n")
	for i := 0; i+1 < len(lines); i += 2 {
		keys, vals := strings.Fields(lines[i]), strings.Fields(lines[i+1])
		for j := 1; j < len(keys) && j < len(vals); j++ {
			n[strings.TrimSuffix(keys[0], ":")+"."+keys[j]], _ = strconv.Atoi(vals[j])
		}
	}
	switch {
	case n["Ip.OutNoRoutes"] > 0 || n["Udp.NoPorts"] > 0:
		return "it uses the network"
	case n["Tcp.AttemptFails"] > 0:
		return "it talks to a program at home"
	}
	return ""
}

func (w *world) watchNetwork() {
	for {
		time.Sleep(time.Second)
		if why := network(); why != "" {
			w.starts.Lock()
			if !w.frozen {
				w.news.Encode(State{Kind: "exit", Text: why})
				w.starts.Unlock()
				return
			}
			w.starts.Unlock()
		}
	}
}
