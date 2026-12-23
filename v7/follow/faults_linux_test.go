package follow

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	jobfiles "mycelium/v7/files"
)

func TestMain(m *testing.M) {
	body.Reexec()
	if len(os.Args) == 6 && os.Args[1] == "shaky" {
		serveShaky(os.Args[2:])
	}
	os.Exit(m.Run())
}

// fault breaks one of the operations that everything here asks for.
type fault struct {
	mu   sync.Mutex
	on   bool
	base string         // where this job is, which is left out of what
	what string         // the operation, and what it is about
	nth  int            // which one of those, 0 for none
	rest bool           // and all after it
	seen map[string]int // how often each was asked for
	disk *rpc.Client    // to the process that has the disk
}

func (f *fault) hits(what string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.on {
		return false
	}
	what = strings.ReplaceAll(what, f.base, "")
	f.seen[what]++
	return what == f.what && (f.seen[what] == f.nth || f.rest && f.seen[what] > f.nth)
}

// turn starts and ends the counting, here and on the disk.
func (f *fault) turn(on bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.on = on
	var seen map[string]int
	if f.disk != nil {
		if err := f.disk.Call("Disk.Turn", on, &seen); err != nil {
			return err
		}
	}
	maps.Copy(f.seen, seen)
	return nil
}

// shaky is a folder on a disk that has the fault.
type shaky struct {
	fs.LoopbackNode
	f *fault
}

func (n *shaky) broken(op, name string) syscall.Errno {
	if n.f.hits(op + " " + filepath.Join(n.Path(nil), name)) {
		return syscall.EIO
	}
	return 0
}

func (n *shaky) Lookup(ctx context.Context, name string, o *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if e := n.broken("lookup", name); e != 0 {
		return nil, e
	}
	return n.LoopbackNode.Lookup(ctx, name, o)
}

func (n *shaky) Getattr(ctx context.Context, h fs.FileHandle, o *fuse.AttrOut) syscall.Errno {
	if e := n.broken("getattr", ""); e != 0 {
		return e
	}
	return n.LoopbackNode.Getattr(ctx, nil, o)
}

func (n *shaky) Setattr(ctx context.Context, h fs.FileHandle, in *fuse.SetAttrIn, o *fuse.AttrOut) syscall.Errno {
	if e := n.broken("setattr", ""); e != 0 {
		return e
	}
	return n.LoopbackNode.Setattr(ctx, nil, in, o)
}

func (n *shaky) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	if e := n.broken("readlink", ""); e != 0 {
		return nil, e
	}
	return n.LoopbackNode.Readlink(ctx)
}

func (n *shaky) Mkdir(ctx context.Context, name string, mode uint32, o *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if e := n.broken("mkdir", name); e != 0 {
		return nil, e
	}
	return n.LoopbackNode.Mkdir(ctx, name, mode, o)
}

func (n *shaky) Rmdir(ctx context.Context, name string) syscall.Errno {
	if e := n.broken("rmdir", name); e != 0 {
		return e
	}
	return n.LoopbackNode.Rmdir(ctx, name)
}

func (n *shaky) Unlink(ctx context.Context, name string) syscall.Errno {
	if e := n.broken("unlink", name); e != 0 {
		return e
	}
	return n.LoopbackNode.Unlink(ctx, name)
}

func (n *shaky) Symlink(ctx context.Context, to, name string, o *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if e := n.broken("symlink", name); e != 0 {
		return nil, e
	}
	return n.LoopbackNode.Symlink(ctx, to, name, o)
}

func (n *shaky) Rename(ctx context.Context, name string, to fs.InodeEmbedder, as string, flags uint32) syscall.Errno {
	if e := n.broken("rename", name); e != 0 {
		return e
	}
	return n.LoopbackNode.Rename(ctx, name, to, as, flags)
}

func (n *shaky) OpendirHandle(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if e := n.broken("opendir", ""); e != 0 {
		return nil, 0, e
	}
	es, e := n.LoopbackNode.Readdir(ctx)
	return &shakyDir{es, n}, 0, e
}

type shakyDir struct {
	fs.DirStream
	n *shaky
}

func (d *shakyDir) Readdirent(context.Context) (*fuse.DirEntry, syscall.Errno) {
	if e := d.n.broken("readdir", ""); e != 0 {
		return nil, e
	}
	if !d.HasNext() {
		return nil, 0
	}
	e, no := d.Next()
	return &e, no
}

func (d *shakyDir) Releasedir(context.Context, uint32) { d.Close() }

func (n *shaky) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if e := n.broken("open", ""); e != 0 {
		return nil, 0, e
	}
	h, _, e := n.LoopbackNode.Open(ctx, flags&^syscall.O_DIRECT)
	return &shakyFile{h: h, n: n}, fuse.FOPEN_DIRECT_IO, e
}

func (n *shaky) Create(ctx context.Context, name string, flags, mode uint32, o *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	if e := n.broken("create", name); e != 0 {
		return nil, nil, 0, e
	}
	i, h, _, e := n.LoopbackNode.Create(ctx, name, flags, mode, o)
	return i, &shakyFile{h: h, n: n}, fuse.FOPEN_DIRECT_IO, e
}

type shakyFile struct {
	h   fs.FileHandle
	n   *shaky
	cut bool // it ends here
}

func (f *shakyFile) Read(ctx context.Context, b []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if e := f.n.broken("read", ""); e != 0 {
		return nil, e
	}
	f.cut = f.cut || f.n.f.hits("cut "+f.n.Path(nil))
	if f.cut {
		return fuse.ReadResultData(nil), 0
	}
	r, e := f.h.(fs.FileReader).Read(ctx, b, off)
	if e != 0 {
		return nil, e
	}
	got, s := r.Bytes(b)
	r.Done()
	return fuse.ReadResultData(got), syscall.Errno(s)
}

func (f *shakyFile) Write(ctx context.Context, b []byte, off int64) (uint32, syscall.Errno) {
	if e := f.n.broken("write", ""); e != 0 {
		return 0, e
	}
	return f.h.(fs.FileWriter).Write(ctx, b, off)
}

func (f *shakyFile) Flush(ctx context.Context) syscall.Errno {
	if e := f.n.broken("close", ""); e != 0 {
		return e
	}
	return f.h.(fs.FileFlusher).Flush(ctx)
}

func (f *shakyFile) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	if e := f.n.broken("fsync", ""); e != 0 {
		return e
	}
	return f.h.(fs.FileFsyncer).Fsync(ctx, flags)
}

func (f *shakyFile) Release(ctx context.Context) syscall.Errno {
	return f.h.(fs.FileReleaser).Release(ctx)
}

// serveShaky is the process that has such a disk. It can't be the test's own,
// and never waits for that: a process that starts another closes copies of its
// open files, and stands still until whoever serves them has answered.
func serveShaky(args []string) {
	f := &fault{base: args[2], seen: map[string]int{}}
	if err := json.Unmarshal([]byte(args[3]), &[]any{&f.what, &f.nth, &f.rest}); err != nil {
		panic(err)
	}
	data := &fs.LoopbackRoot{Path: args[0]}
	data.NewNode = func(r *fs.LoopbackRoot, _ *fs.Inode, _ string, _ *syscall.Stat_t) fs.InodeEmbedder {
		return &shaky{LoopbackNode: fs.LoopbackNode{RootData: r}, f: f}
	}
	root := data.NewNode(data, nil, "", nil)
	data.RootNode = root
	none := time.Duration(0)
	if _, err := fs.Mount(args[1], root, &fs.Options{EntryTimeout: &none, AttrTimeout: &none, NegativeTimeout: &none,
		MountOptions: fuse.MountOptions{AllowOther: true, DirectMountStrict: true, DisableXAttrs: true, DisableSplice: true, MaxWrite: 1 << 20, FsName: "shaky"}}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	srv := rpc.NewServer()
	if err := srv.RegisterName("Disk", &disk{f}); err != nil {
		panic(err)
	}
	srv.ServeConn(stdio{os.Stdin, os.Stdout})
	os.Exit(0) // the test is done with it
}

type disk struct{ f *fault }

func (d *disk) Turn(on bool, seen *map[string]int) error {
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	d.f.on, *seen = on, maps.Clone(d.f.seen)
	return nil
}

type stdio struct {
	io.ReadCloser
	io.Writer
}

// shake mounts real at at, with the fault.
func shake(t *testing.T, real, at string, f *fault) func() {
	t.Helper()
	which, err := json.Marshal([]any{f.what, f.nth, f.rest})
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/proc/self/exe", "shaky", real, at, f.base, string(which))
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	f.disk = rpc.NewClient(stdio{out, in})
	if err := f.turn(false); err != nil {
		t.Skip("no disk to break: ", err, cmd.Wait())
	}
	return func() {
		_ = syscall.Unmount(at, syscall.MNT_DETACH)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
}

// lines passes a donor's connections on and has the fault too.
func lines(t *testing.T, f *fault, to string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			on, err := net.Dial("tcp", to)
			if err != nil {
				c.Close()
				continue
			}
			pass := func(to, from net.Conn, way string) {
				defer to.Close()
				defer from.Close()
				b := make([]byte, 1<<20)
				for {
					n, err := from.Read(b)
					if err != nil || f.hits("line "+way) {
						return
					}
					if _, err := to.Write(b[:n]); err != nil {
						return
					}
				}
			}
			go pass(on, c, "there")
			go pass(c, on, "back")
		}
	}()
	return l.Addr().String()
}

// The job looks at everything a job can meet, and takes whatever it is told
// for an answer.
const looks = `
cd "$WORK"
for f in "$ENV"/lib/* sub/* "$ENV"/none "$SAVE"/*; do
	if [ -L "$f" ]; then echo "link $f"; elif [ -d "$f" ]; then echo "folder $f"; elif [ -e "$f" ]; then echo "file $f $(cat "$f" 2>/dev/null | cksum)"; else echo "no $f"; fi
done >seen.txt 2>/dev/null
mkdir -p made/deep
cat "$ENV/lib/big" >made/deep/big 2>/dev/null
cat in.txt >>changed.txt 2>/dev/null
echo "$(cat in.txt 2>/dev/null) of $(ls sub 2>/dev/null | wc -l)"
exit 0
`

type ran struct {
	out     string
	left    map[string]string
	trouble error
}

// job runs it once with one fault, through all that a guest and the machine
// under it do.
func (f *fault) job(t *testing.T) (r ran) {
	base, err := os.MkdirTemp("/srv", "myce-") // the job has a temporary folder of its own
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(base)
	f.base, f.seen = base, map[string]int{}
	real, at := base+"/real", base+"/at"
	for p, s := range map[string]string{"/envs/a/lib/one": "one", "/envs/a/lib/big": strings.Repeat("0123456789abcde\n", (body.Chunk+100<<10)/16), "/envs/a/lib/empty": "", "/envs/a/lib/dir/x": "x",
		"/work/in.txt": "input", "/work/changed.txt": "was", "/work/same.txt": "same", "/work/sub/a": "a", "/work/sub/b": "b", "/work/made/old": "old", "/save/kept": "from before", "/start/.program": ""} {
		write(t, real+p, s)
	}
	emptyDisk(t, real+"/start")
	for _, err := range []error{os.Symlink("one", real+"/envs/a/lib/link"), os.Mkdir(at, 0o755), os.MkdirAll(base+"/shared", 0o755), os.Mkdir(base+"/disk", 0o755), syscall.Mount("t", base+"/disk", "tmpfs", 0, ""),
		os.Symlink(at+"/work", base+"/shared/0"), os.Symlink(at+"/save", base+"/shared/1"), os.Symlink(at+"/cache", base+"/shared/2")} {
		if err != nil {
			t.Skip(err)
		}
	}
	defer syscall.Unmount(base+"/disk", syscall.MNT_DETACH) // before the folder goes
	defer shake(t, real, at, f)()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	d := serveFor(ctx, Lend{State: base + "/state", Open: []string{at + "/envs"}})
	d.Body.URL = lines(t, f, d.Body.URL)
	p := Plan{Kind: "k", Roots: []string{at + "/envs/a"}, Dir: at + "/start", Cache: at + "/cache", Known: base + "/known", Folders: []folder{{Path: at + "/work", Seen: at + "/work", Own: true}}}
	launch := contract.Launch{Outputs: map[string]string{"seen.txt": "", "changed.txt": "", "same.txt": "", "made/": "", "ma*/deep/*": ""}}

	if err := f.turn(true); err != nil {
		t.Fatal(err)
	}
	defer f.turn(false)
	if r.trouble = fetchAll(ctx, d, p); r.trouble != nil {
		return
	}
	s := newShelf(ctx, d, p)
	s.lost = cancel
	if s.uses, r.trouble = opens(p.Cache); r.trouble != nil {
		return
	}
	defer s.uses.Close()
	if r.trouble = s.remember(p.Known); r.trouble != nil {
		return
	}
	srv := rpc.NewServer()
	if err := srv.RegisterName("Files", &files{s, nil, 2}); err != nil {
		t.Fatal(err)
	}
	mac, guest := net.Pipe()
	go srv.ServeConn(mac)
	defer guest.Close()
	orders, none := io.Pipe()
	defer none.Close()
	var out strings.Builder
	var mu sync.Mutex
	q := begin{Own: []string{at + "/work"}, Bring: slices.Collect(maps.Keys(launch.Outputs)), Saves: "/saves", Theirs: "1",
		Child: body.Child{Path: "/bin/sh", Argv: []string{"sh", "-c", looks}, Cwd: "/", Umask: 0o022, Host: "h", Env: []string{"PATH=/usr/bin:/bin", "WORK=" + at + "/work", "ENV=" + at + "/envs/a", "SAVE=/saves"}}}
	home := &donorFiles{c: rpc.NewClient(guest), shared: base + "/shared"}
	in := room{base + "/shared", base + "/disk"}
	end, _, err := in.run(home, q, gob.NewDecoder(orders), func(m said) {
		if m.Out != nil {
			mu.Lock()
			out.Write(m.Out.Data)
			mu.Unlock()
		}
	}, &said{})
	for _, m := range []string{"/job/m", "/job/f"} {
		_ = syscall.Unmount(base+"/disk"+m, syscall.MNT_DETACH)
	}
	if err == nil && end.Why != "" {
		err = errors.New(end.Why)
	}
	if r.trouble = err; err != nil {
		return
	}
	names, err := jobfiles.Collect(at+"/work", launch)
	if c, _ := jobfiles.CauseOf(err); err != nil && c.Class != "host" {
		seen, _ := os.ReadFile(real + "/work/seen.txt")
		t.Errorf("%s: the job is blamed: %v\n%.900s%.900s", f.what, err, out.String(), seen)
	}
	if r.trouble = err; err != nil {
		return
	}
	if err := f.turn(false); err != nil {
		t.Fatal(err)
	}
	r.out, r.left = fmt.Sprintf("%d %d %s", end.Code, end.Signal, strings.ReplaceAll(out.String(), base, "")), map[string]string{}
	for _, n := range names {
		b, err := os.ReadFile(real + "/work/" + n)
		if err != nil {
			t.Fatal(err)
		}
		r.left[n] = string(bytes.ReplaceAll(b, []byte(base), nil))
	}
	return
}

// Whatever fails under a job, wherever it does, the job's result is either the
// right one or none. Every operation of a small job fails once here: each look
// and read on the lending machine and on this one, each write, and the line
// between them.
func TestAnyFaultLeavesTheRightResultOrNone(t *testing.T) {
	if !asRoot(t) {
		return
	}
	var clean fault
	want := clean.job(t)
	if want.trouble != nil || len(want.left) != 5 || !strings.Contains(want.left["seen.txt"], "file /saves/kept") || !strings.HasPrefix(want.out, "0 0 input of 2") {
		t.Fatalf("without a fault: %v\n%q\n%.600q", want.trouble, want.out, want.left)
	}
	// Each different operation fails the first time it is asked for, and those
	// that many places share now and then after that. EVERY=1 takes them all,
	// which is a few thousand and minutes.
	var faults []*fault
	for what, n := range clean.seen {
		step := max(n/10, 20)
		if os.Getenv("EVERY") != "" {
			step = 1
		}
		for i := 1; i <= n; i += step {
			faults = append(faults, &fault{what: what, nth: i})
		}
	}
	var mu sync.Mutex
	right, none := 0, 0
	slots := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for _, f := range faults {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			done := make(chan ran, 1)
			go func() { done <- f.job(t) }()
			var got ran
			select {
			case got = <-done:
			case <-time.After(3 * time.Minute):
				t.Errorf("%s, %d: never ends", f.what, f.nth)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case got.trouble != nil:
				none++
			case got.out != want.out || !maps.Equal(got.left, want.left):
				t.Errorf("%s, %d: accepted, but wrong: %q\n%.900q", f.what, f.nth, got.out, got.left)
			default:
				right++
			}
		})
	}
	wg.Wait()
	t.Logf("%d faults: %d right results, %d refused", len(faults), right, none)
}

// A job's own disk that fails says so to nobody but the kernel. The machine's
// disk running full under a guest looks the same.
func TestAFailedDiskIsNoticed(t *testing.T) {
	if !asRoot(t) {
		return
	}
	if makesDisks() == "" {
		t.Skip("no mkfs.ext4")
	}
	base := t.TempDir()
	f := &fault{base: base, seen: map[string]int{}, what: "write disk", nth: 8, rest: true}
	write(t, base+"/real/disk", "")
	for _, err := range []error{os.Mkdir(base+"/at", 0o755), os.Mkdir(base+"/m", 0o755), os.Truncate(base+"/real/disk", 64<<20)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if out, err := exec.Command(makesDisks(), "-q", "-F", base+"/real/disk").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	defer shake(t, base+"/real", base+"/at", f)()
	out, err := exec.Command("losetup", "--show", "-f", base+"/at/disk").CombinedOutput()
	if err != nil {
		t.Skipf("%v: %s", err, out)
	}
	loop := strings.TrimSpace(string(out))
	defer exec.Command("losetup", "-d", loop).Run()
	if err := syscall.Mount(loop, base+"/m", "ext4", 0, ""); err != nil {
		t.Skip(err)
	}
	defer syscall.Unmount(base+"/m", syscall.MNT_DETACH)
	if why, err := diskTrouble(filepath.Base(loop)); why != "" || err != nil {
		t.Fatalf("a disk that works: %q, %v", why, err)
	}
	if err := f.turn(true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base+"/m/f", make([]byte, 32<<20), 0o600); err != nil {
		t.Logf("the program was told: %v", err)
	}
	why, err := diskTrouble(filepath.Base(loop))
	if t.Logf("%q", why); why == "" || err != nil {
		t.Errorf("a disk that lost something passes for one that works: %v, %v", err, f.seen)
	}
}

// asRoot says whether this test is root. Where it may become root it runs the
// test again that way, and passes or fails with it.
func asRoot(t *testing.T) bool {
	if os.Getuid() == 0 {
		return true
	}
	if os.Getenv("CI") != "true" {
		t.Skip("mounting takes root")
	}
	out, err := exec.Command("sudo", "-n", os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$").CombinedOutput()
	if t.Logf("%s", out); err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Fatal("as root: ", err)
	}
	return false
}
