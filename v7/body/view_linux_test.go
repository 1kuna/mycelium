package body

import (
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"golang.org/x/sys/unix"
)

func TestMain(m *testing.M) {
	Reexec()
	os.Exit(m.Run())
}

// here is this machine as a home.
type here struct{}

func (here) List(d string) (*Listing, error) {
	es, err := os.ReadDir(d)
	if err != nil {
		return &Listing{Err: int(syscall.ENOENT)}, nil
	}
	l := &Listing{Ents: map[string]*Meta{}}
	for _, e := range es {
		l.Ents[e.Name()] = Lstat(filepath.Join(d, e.Name()))
	}
	return l, nil
}

func (here) Place(p, _ string) (string, error)  { return p, nil }
func (h here) Again(d string) (*Listing, error) { return h.List(d) }
func (here) InUse(what string) (bool, error)    { return InUse(what) }

// asRoot says whether this test is root. Where it may become root it runs the
// test again that way, and passes or fails with it.
func asRoot(t *testing.T) bool {
	if os.Getuid() == 0 {
		return true
	}
	if os.Getenv("CI") != "true" {
		t.Skip("mounting takes root")
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "out"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c := exec.Command("sudo", "-n", os.Args[0], "-test.v", "-test.timeout=30s", "-test.run=^"+t.Name()+"$")
	c.Stdout, c.Stderr = f, f
	if err := c.Start(); err != nil {
		t.Fatal("as root: ", err)
	}
	// A process stuck in the kernel can't be killed, so this doesn't wait for that.
	ended := make(chan error, 1)
	go func() { ended <- c.Wait() }()
	select {
	case err = <-ended:
	case <-time.After(40 * time.Second):
		err = errors.New("it doesn't end")
	}
	out, _ := os.ReadFile(f.Name())
	if t.Logf("%s", out); err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Fatal("as root: ", err)
	}
	return false
}

func TestAJobSeesHomeAndChangesNothingThere(t *testing.T) {
	if !asRoot(t) {
		return
	}
	room, work := t.TempDir(), t.TempDir()
	if err := syscall.Mount("t", room, "tmpfs", 0, ""); err != nil {
		t.Skip(err)
	}
	defer syscall.Unmount(room, syscall.MNT_DETACH)
	if err := os.WriteFile(work+"/in", []byte("from home\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(work+"/pipe", 0o600); err != nil {
		t.Fatal(err)
	}
	v, err := Mount(room, here{}, nil)
	if err != nil {
		t.Skip(err)
	}
	defer v.Close(room)
	run := func(script string, signal syscall.Signal) (string, Ending) {
		var out strings.Builder
		e := v.Run(room, Child{Own: []string{work}, Path: "sh", Argv: []string{"sh", "-c", script}, Env: []string{"PATH=/usr/bin:/bin"}, Cwd: work, Umask: 0o022, Host: "there",
			Emit: func(o Out) { out.Write(o.Data) },
			Started: func(send func(syscall.Signal)) {
				if signal != 0 {
					time.AfterFunc(300*time.Millisecond, func() { send(signal) })
				}
			}})
		return out.String(), e
	}
	if out, e := run("cat in; uname -n; echo changed >in; echo made >out; sleep 60 & exit 3", 0); out != "from home\nthere\n" || e.Code != 3 || e.Signal != 0 || e.Why != "" {
		t.Errorf("%q, %+v", out, e)
	}
	if out, e := run("trap 'echo saved; exit 4' TERM; sleep 60 & wait", syscall.SIGTERM); out != "saved\n" || e.Code != 4 {
		t.Errorf("a stop did not reach it: %q, %+v", out, e)
	}
	if _, e := run("kill -9 $$", 0); e.Code != 137 || e.Signal != 9 || e.Why != "" {
		t.Errorf("%+v", e)
	}
	if b, _ := os.ReadFile(work + "/in"); string(b) != "from home\n" || Lstat(work+"/out") != nil {
		t.Errorf("home changed: %q", b)
	}
	if b, _ := os.ReadFile(room + "/m" + work + "/out"); string(b) != "made\n" {
		t.Errorf("what it made is not in the view: %q", b)
	}
	if opened, _ := v.Seen(); len(opened) == 0 {
		t.Error("nothing says what it opened")
	}
	if _, e := run("cat pipe", 0); e.Why == "" {
		t.Error("a pipe that nobody here writes to was taken for an answer")
	}
}

// calm is a home where nothing is expected to change.
type calm struct{ here }

func (calm) List(d string) (*Listing, error) {
	l, err := here{}.List(d)
	l.Still = true
	return l, err
}

// A guest never gives a result that the machine itself wouldn't: a job that
// needs more than a guest has is told apart from one that doesn't.
func TestAJobThatReachesFurtherIsNoticed(t *testing.T) {
	if !asRoot(t) {
		return
	}
	home, own := t.TempDir(), t.TempDir()
	if err := os.WriteFile(home+"/there", []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	uc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer uc.Close()
	_, udp, _ := net.SplitHostPort(uc.LocalAddr().String())
	for script, reaches := range map[string]string{
		"cat /proc/net/tcp >l; sleep 1":                                          "/net/tcp",
		"cat /proc/locks >l":                                                     "/proc/locks",
		"cat /proc/self/mountinfo /proc/net/dev /proc/cpuinfo >l":                "",
		"cat " + home + "/there; echo x >f; mkdir d; mv f d; rm -r d":            "",
		"echo x >/tmp/mine; mkdir /tmp/d; rm -r /tmp/mine /tmp/d":                "",
		"[ -e " + home + "/none ] || [ -e /dev/none ] || exit 0":                 "",
		"mkdir " + home + "/__pycache__; echo x >" + home + "/__pycache__/a.pyc": "",
		"mkdir /tmp/.criu.move_mount_set_group.055nAt; sleep 1":                  "", // the freezer's
		"echo x >/tmp/left":                                           "/tmp/left",
		"echo x >/tmp/.criu.left":                                     "/tmp/.criu.left",
		"mkdir " + home + "/new":                                      home + "/new",
		"echo y >>" + home + "/there":                                 home + "/there",
		"rm " + home + "/there":                                       home + "/there",
		"chmod 700 " + home:                                           home,
		"[ -e /dev/tty0 ] || [ -e /dev/console ] || exit 0":           "/dev/",
		"(echo >/dev/tcp/192.0.2.1/80) 2>/dev/null; exit 0":           "192.0.2.1:80",
		"(echo >/dev/udp/192.0.2.1/53) 2>/dev/null; exit 0":           "192.0.2.1:53",
		"(echo >/dev/tcp/2001:db8::1/80) 2>/dev/null; exit 0":         "[2001:db8::1]:80",
		"(echo >/dev/tcp/127.0.0.1/" + port + ") 2>/dev/null; exit 0": "tcp " + port,
		"(echo >/dev/udp/127.0.0.1/" + udp + ") 2>/dev/null; exit 0":  "udp " + udp,
		"(echo >/dev/tcp/127.0.0.1/1) 2>/dev/null; exit 0":            "", // nobody listens at home either
		"while [ ! -e " + home + "/later ]; do sleep .1; done":        home + "/later",
		"sleep 2 # and its own folder goes":                           "",
	} {
		own := own
		if strings.Contains(script, "own folder goes") { // as after a save, when it wakes on the same machine
			at := t.TempDir() + "/attempt-1"
			if own = at + "/work"; os.MkdirAll(own, 0o755) != nil {
				t.Fatal("no folder")
			}
			time.AfterFunc(time.Second, func() { _, _ = os.RemoveAll(at), os.MkdirAll(own, 0o700) })
		}
		started := func(func(syscall.Signal)) {}
		if reaches == home+"/later" { // only here: it must not be there before this one looks
			started = func(func(syscall.Signal)) {
				time.AfterFunc(time.Second, func() { _ = os.WriteFile(home+"/later", nil, 0o644) })
			}
		}
		room := t.TempDir()
		if err := syscall.Mount("t", room, "tmpfs", 0, ""); err != nil {
			t.Skip(err)
		}
		v, err := Mount(room, here{}, nil)
		if err != nil {
			t.Skip(err)
		}
		began := time.Now()
		e := v.Run(room, Child{Path: "bash", Argv: []string{"bash", "-c", script}, Env: []string{"PATH=/usr/bin:/bin"}, Cwd: own, Own: []string{own}, Umask: 0o022, Host: "there",
			Emit: func(o Out) { t.Logf("%s: %s", script, o.Data) }, Started: started})
		if e.Closed != (reaches != "") || !strings.Contains(e.Why, reaches) || reaches == "" && (e.Why != "" || e.Code != 0) {
			t.Errorf("%s: %+v", script, e)
		}
		t.Logf("%s: %q after %s", script, e.Why, time.Since(began).Round(time.Millisecond))
		if b, _ := os.ReadFile(home + "/there"); string(b) != "x" {
			t.Fatalf("%s changed home", script)
		}
		_ = v.Close(room)
		_ = syscall.Unmount(room, syscall.MNT_DETACH)
	}
}

func TestRecordsChangeThatDisappearedAfterScan(t *testing.T) {
	up := t.TempDir()
	file := filepath.Join(up, "changed")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var v View
	path, err := v.outside(up, nil)
	if err != nil || path != "/changed" {
		t.Fatalf("first scan found %q, %v", path, err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if !v.recordChange(path, err) {
		t.Fatal("first scan's change was ignored")
	}
	_, why := v.Seen()
	if why == "" || !v.Met() {
		t.Fatalf("change was not recorded as a reach: reason %q, reach %v", why, v.Met())
	}
}

// By the time a lock is heard of, its file's number may be another file's.
func TestALockCountsWhenItsFileIsNotNamed(t *testing.T) {
	own := t.TempDir()
	f, err := os.Create(own + "/new")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c := &calls{own: []string{own}}
	for _, call := range []int{unix.SYS_FLOCK, unix.SYS_FCNTL} {
		e := &event{call: call, pid: os.Getpid(), args: [4]uint64{uint64(f.Fd())}}
		if why, _ := c.reach(e); why == "" {
			t.Errorf("call %d on a file the kernel didn't name was taken for %s", call, f.Name())
		}
		e.paths = []string{f.Name()}
		if why, _ := c.reach(e); why != "" {
			t.Errorf("call %d on its own file: %s", call, why)
		}
	}
}

func TestOneFileThatCannotBeShownHidesNoOther(t *testing.T) {
	udp := func(at int) (int, *unix.SockaddrInet4) {
		fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_NONBLOCK, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Close(fd) })
		if err := unix.Bind(fd, &unix.SockaddrInet4{Port: at, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
			t.Fatal(err)
		}
		to, _ := unix.Getsockname(fd)
		return fd, to.(*unix.SockaddrInet4)
	}
	looks, here := udp(0)
	w := &wire{looks: looks}
	gone, there := udp(0)
	_ = unix.Close(gone)
	if err := errors.Join(unix.Connect(w.looks, there), unix.Send(w.looks, []byte("x"), 0)); err != nil { // so its next read fails
		t.Fatal(err)
	}
	locks, err := unix.Open("/proc/locks", unix.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	e := unix.FanotifyEventMetadata{Event_len: unix.FAN_EVENT_METADATA_LEN, Fd: int32(locks), Pid: 1}
	from, _ := udp(there.Port)
	if err := unix.Sendto(from, unsafe.Slice((*byte)(unsafe.Pointer(&e)), unsafe.Sizeof(e)), 0, here); err != nil {
		t.Fatal(err)
	}
	if p := w.looked(); p != "/proc/locks" {
		t.Fatalf("saw %q", p)
	}
}

func TestACopyIsRefusedWhenItsProgramsCannotBeListed(t *testing.T) {
	if ps, err := processes(); err == nil {
		t.Fatalf("there is no job here, but %d programs", len(ps))
	}
}

// What a file takes on its disk and its extended attributes are home's too.
func TestAFileLooksAsAtHome(t *testing.T) {
	if !asRoot(t) {
		return
	}
	home, room := t.TempDir(), t.TempDir()
	at := home + "/sparse"
	if err := errors.Join(os.WriteFile(at, []byte("x"), 0o644), os.Truncate(at, 100<<20), os.WriteFile(home+"/plain", nil, 0o644)); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(unix.Setxattr(at, "user.a", []byte("b"), 0), syscall.Mount("t", room, "tmpfs", 0, "")); err != nil {
		t.Skip(err)
	}
	defer syscall.Unmount(room, syscall.MNT_DETACH)
	v, err := Mount(room, here{}, nil)
	if err != nil {
		t.Skip(err)
	}
	defer v.Close(room)
	var is, was syscall.Stat_t
	if err := errors.Join(syscall.Lstat(at, &was), syscall.Lstat(room+"/m"+at, &is)); err != nil || is.Blocks != was.Blocks {
		t.Errorf("it takes %d blocks, at home %d, %v", is.Blocks, was.Blocks, err)
	}
	for _, p := range []string{at, home + "/plain", home} {
		if got, want := attrs(room+"/m"+p), attrs(p); !maps.Equal(got, want) {
			t.Errorf("%s has %q, at home %q", p, got, want)
		}
	}
	if !maps.Equal(attrs(at), map[string]string{"user.a": "b"}) {
		t.Errorf("%q", attrs(at))
	}
}

// A port that a program chose itself, where others can reach it, is a reach. One
// that the kernel picks, as for any client, is not.
func TestAChosenPortIsAReach(t *testing.T) {
	for at, want := range map[string]string{
		"0.0.0.0:8000": "port 8000", "[::]:8000": "port 8000", "10.0.2.15:53": "port 53", "[::ffff:10.0.2.15]:53": "port 53",
		"0.0.0.0:0": "", "[::]:0": "", "127.0.0.1:8000": "", "127.0.0.5:8000": "", "[::1]:8000": "", "[::ffff:127.0.0.1]:8000": "",
	} {
		a := netip.MustParseAddrPort(at)
		b := binary.NativeEndian.AppendUint16(nil, map[bool]uint16{true: unix.AF_INET, false: unix.AF_INET6}[a.Addr().Is4()])
		b = binary.BigEndian.AppendUint16(b, a.Port())
		if a.Addr().Is6() {
			b = append(b, 0, 0, 0, 0) // the flow
		}
		if got := waits(append(append(b, a.Addr().AsSlice()...), make([]byte, 8)...)); got != want {
			t.Errorf("%s: %q, want %q", at, got, want)
		}
	}
}

// A job that moved keeps every file it knew, whatever happened at home
// meanwhile, and no two of its files are ever taken for one.
func TestFilesStayThemselvesAfterAMove(t *testing.T) {
	if !asRoot(t) {
		return
	}
	home := t.TempDir()
	for _, n := range []string{"a", "b", "c"} {
		if err := os.WriteFile(home+"/"+n, []byte(n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	look := func(known map[string]*Listing) (string, map[string]*Listing) {
		room := t.TempDir()
		if err := syscall.Mount("t", room, "tmpfs", 0, ""); err != nil {
			t.Skip(err)
		}
		defer syscall.Unmount(room, syscall.MNT_DETACH)
		v, err := Mount(room, calm{}, known)
		if err != nil {
			t.Skip(err)
		}
		defer v.Close(room)
		var out strings.Builder
		e := v.Run(room, Child{Path: "sh", Argv: []string{"sh", "-c", "stat -c '%n %i %s %Y' *"}, Env: []string{"PATH=/usr/bin:/bin"}, Cwd: home, Umask: 0o022, Host: "there",
			Emit: func(o Out) { out.Write(o.Data) }, Started: func(func(syscall.Signal)) {}})
		if e.Code != 0 || e.Why != "" {
			t.Fatalf("%s, %+v", out.String(), e)
		}
		return out.String(), v.Dirs()
	}
	before, known := look(nil)
	// Home gives the numbers of files that are gone to others.
	for _, n := range []string{"a", "b"} {
		if err := os.Remove(home + "/" + n); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []string{"b", "a", "d"} {
		if err := os.WriteFile(home+"/"+n, []byte("other "+n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := look(known)
	if after != before {
		t.Errorf("before the move:\n%safter it:\n%s", before, after)
	}
	seen := map[string]bool{}
	for l := range strings.Lines(after) {
		if f := strings.Fields(l); seen[f[1]] {
			t.Errorf("two files have one number:\n%s", after)
		} else {
			seen[f[1]] = true
		}
	}
}

// A long job may open the same files millions of times. What the view
// remembers of that must not grow with it.
func TestOpenedFilesAreRememberedOnce(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	v := &View{home: here{}}
	for range 100 {
		f, err := v.open(p, "")
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	if n, _ := v.Seen(); len(n) != 1 {
		t.Errorf("one file is remembered %d times", len(n))
	}
}

type keepsBack struct{ here }

func (keepsBack) List(d string) (*Listing, error) {
	if d == "/mnt" {
		return &Listing{Closed: []string{"data"}}, nil
	}
	return here{}.List(d)
}

// What home has and doesn't show is never taken for something that isn't there.
func TestWhatIsKeptBackEndsTheJob(t *testing.T) {
	if !asRoot(t) {
		return
	}
	for script, closed := range map[string]bool{"cat /mnt/data || true": true, "ls /mnt": true, "cat /mnt/none || true": false, "ls / >/dev/null": false} {
		room := t.TempDir()
		if err := syscall.Mount("t", room, "tmpfs", 0, ""); err != nil {
			t.Skip(err)
		}
		defer syscall.Unmount(room, syscall.MNT_DETACH)
		v, err := Mount(room, keepsBack{}, nil)
		if err != nil {
			t.Skip(err)
		}
		defer v.Close(room)
		e := v.Run(room, Child{Path: "sh", Argv: []string{"sh", "-c", script}, Env: []string{"PATH=/usr/bin:/bin"}, Cwd: "/", Umask: 0o022, Host: "there",
			Emit: func(Out) {}, Started: func(func(syscall.Signal)) {}})
		if e.Closed != closed || (e.Why != "") != closed {
			t.Errorf("%s: %+v", script, e)
		}
	}
}

// faulty is this machine as a home where one thing goes wrong.
type faulty struct {
	here
	dir  string // can't be listed
	from string // the file that is
	to   string // served from here
}

func (f faulty) List(d string) (*Listing, error) {
	if f.dir != "" && d == f.dir {
		return &Listing{Err: int(syscall.EIO)}, nil // what follow answers when its ReadDir fails
	}
	return f.here.List(d)
}

func (f faulty) Place(p, sig string) (string, error) {
	if p == f.from {
		return f.to, nil
	}
	return p, nil
}

// bad is a file whose second MiB can't be read.
type bad struct{ fs.Inode }

func (b *bad) Getattr(_ context.Context, _ fs.FileHandle, o *fuse.AttrOut) syscall.Errno {
	o.Mode, o.Size = 0o444, 2<<20
	return 0
}

// Open spares this file the question that closing it asks. The view can leave
// it open, and whatever this process starts next closes its copy. It would wait
// for an answer from here, while this process may be waiting for it to start.
func (b *bad) Open(context.Context, uint32) (fs.FileHandle, uint32, syscall.Errno) {
	return nil, fuse.FOPEN_NOFLUSH, 0
}

func (b *bad) Read(_ context.Context, _ fs.FileHandle, d []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off+int64(len(d)) > 1<<20 {
		return nil, syscall.EIO
	}
	return fuse.ReadResultData(make([]byte, len(d))), 0
}

type badRoot struct{ fs.Inode }

func (r *badRoot) OnAdd(ctx context.Context) {
	r.AddChild("f", r.NewPersistentInode(ctx, &bad{}, fs.StableAttr{}), false)
}

func TestFaultsUnderTheViewEndTheJob(t *testing.T) {
	if !asRoot(t) {
		return
	}
	work, back := t.TempDir(), t.TempDir()
	for p, n := range map[string]int{"/dir/data": 1, "/big": 2 << 20, "/short": 1} {
		_ = os.MkdirAll(filepath.Dir(work+p), 0o755)
		if err := os.WriteFile(work+p, make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.WriteFile(work+"/whole", []byte("whole\n"), 0o644)
	_ = os.WriteFile(work+"/part", []byte("wh"), 0o644)
	_, err := fs.Mount(back, &badRoot{}, &fs.Options{MountOptions: fuse.MountOptions{AllowOther: true, DirectMountStrict: true}})
	if err != nil {
		t.Skip(err)
	}
	// A view that closes while the job still reads can leave a file here open.
	// This process would then wait for itself when it exits, for good, unless
	// nothing asks this filesystem any more.
	defer syscall.Unmount(back, syscall.MNT_FORCE|syscall.MNT_DETACH)
	for name, c := range map[string]struct {
		home   faulty
		script string
	}{
		"a folder that can't be listed": {faulty{dir: work + "/dir"}, "n=$(ls " + work + "/dir 2>/dev/null | wc -l); echo files: $n"},
		"an error inside a file":        {faulty{from: work + "/big", to: back + "/f"}, "n=$(cat " + work + "/big 2>/dev/null | wc -c); echo bytes: $n of 2097152"},
		"a file cut short":              {faulty{from: work + "/whole", to: work + "/part"}, "echo contents: $(cat " + work + "/whole)"},
	} {
		room := t.TempDir()
		if err := syscall.Mount("t", room, "tmpfs", 0, ""); err != nil {
			t.Skip(err)
		}
		v, err := Mount(room, c.home, nil)
		if err != nil {
			t.Skip(err)
		}
		var mu sync.Mutex // its output and its errors come side by side
		var out string
		e := v.Run(room, Child{Path: "sh", Argv: []string{"sh", "-c", c.script}, Env: []string{"PATH=/usr/bin:/bin"}, Cwd: "/", Umask: 0o022, Host: "h",
			Emit: func(o Out) { mu.Lock(); defer mu.Unlock(); out += string(o.Data) }, Started: func(func(syscall.Signal)) {}})
		if e.Why == "" && e.Code == 0 {
			t.Errorf("%s: accepted, having printed %q", name, out)
		} else {
			t.Logf("%s: %+v %q", name, e, out)
		}
		_ = v.Close(room)
		_ = syscall.Unmount(room, syscall.MNT_DETACH)
	}
}

// The process around a guest closes it and ends, as follow.Main does when a job
// ends by itself. A stand-in for firecracker is enough: only the folder counts.
func TestAGuestsFolderGoesWithIt(t *testing.T) {
	if kit := os.Getenv("TEST_GUEST_KIT"); kit != "" {
		g, err := startGuest(filepath.Join(kit, Kernel), "none", Machine{CPUs: 1, Memory: 1 << 30}, os.Stderr)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		g.close()
		os.Exit(0)
	}
	kit, tmp := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(kit, Firecracker), []byte("#!/bin/sh\nexec sleep 20\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	const n = 20
	for range n {
		c := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
		c.Env = append(os.Environ(), "TEST_GUEST_KIT="+kit, "TMPDIR="+tmp)
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
	left, _ := filepath.Glob(kit + "/look*")
	if len(left) != 0 {
		t.Errorf("%d of %d guests left their folder behind", len(left), n)
	}
}
