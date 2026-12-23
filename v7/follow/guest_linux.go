package follow

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/rpc"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
)

func uname() [3]string {
	var u unix.Utsname
	_ = unix.Uname(&u)
	return [3]string{unix.ByteSliceToString(u.Nodename[:]), unix.ByteSliceToString(u.Release[:]), unix.ByteSliceToString(u.Version[:])}
}

const shared = body.Room + "/shared"

var waiting struct {
	sync.Mutex
	files io.ReadWriteCloser
	ready *sync.Cond
}

func init() { waiting.ready = sync.NewCond(&waiting) }

// InGuest serves one connection of a guest that belongs to one job. h is what
// opened it.
func InGuest(c io.ReadWriteCloser, isFiles bool) {
	if isFiles {
		waiting.Lock()
		waiting.files = c
		waiting.Unlock()
		waiting.ready.Broadcast()
		return
	}
	out := gob.NewEncoder(c)
	var mu sync.Mutex
	say := func(m said) { mu.Lock(); defer mu.Unlock(); _ = out.Encode(m) }
	in := gob.NewDecoder(c)
	var q begin
	if err := in.Decode(&q); err != nil {
		say(said{End: &body.Ending{Why: "guest: " + err.Error()}})
		return
	}
	if q.Try {
		var end body.Ending
		if err := intel(); err != nil {
			end.Why = "running Intel programs: " + err.Error()
		}
		say(said{End: &end})
		return
	}
	waiting.Lock()
	for waiting.files == nil {
		waiting.ready.Wait()
	}
	home := &donorFiles{c: rpc.NewClient(waiting.files)}
	waiting.Unlock()
	if !body.Here() {
		ts := unix.NsecToTimeval(q.Now)
		_ = unix.Settimeofday(&ts)
	}
	stop := make(chan struct{})
	go func() {
		for {
			u := measure()
			say(said{Use: &u})
			select {
			case <-stop:
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	end, opened := run(home, q, in, say)
	close(stop)
	u := measure()
	say(said{Use: &u})
	say(said{End: &end, Opened: opened, OOM: oomKills() > 0})
	if !body.Here() {
		unix.Sync()
	}
}

func run(home *donorFiles, q begin, in *gob.Decoder, say func(said)) (body.Ending, []string) {
	fail := func(err error) (body.Ending, []string) { return body.Ending{Why: "guest: " + err.Error()}, nil }
	disk := body.Room + "/disk"
	if !body.Here() {
		if err := errors.Join(os.MkdirAll(shared, 0o755), os.MkdirAll(disk, 0o755)); err != nil {
			return fail(err)
		}
		if err := unix.Mount("myce", shared, "virtiofs", 0, ""); err != nil {
			return fail(fmt.Errorf("shared folders: %w", err))
		}
		if err := unix.Mount("/dev/vda", disk, "ext4", unix.MS_NOATIME, "nobarrier"); err != nil {
			return fail(fmt.Errorf("its disk: %w", err))
		}
	}
	if q.Intel {
		if err := intel(); err != nil {
			return fail(fmt.Errorf("running Intel programs: %w", err))
		}
	}
	store, err := body.NewStore(body.Room + "/store")
	if err != nil {
		return fail(err)
	}
	dir := disk + "/job"
	v, err := body.Mount(dir, dir+"/u", dir+"/w", body.NewCache(home, "donor", store))
	if err != nil {
		return fail(err)
	}
	c := q.Child
	c.Hold, c.Alone = []string{"/run"}, body.Here()
	if q.Intel && c.Alone {
		c.Bind = [][2]string{{body.Room + "/intel", body.Translator}, {body.Room + "/intel-cache", body.Translator + "-cache"}}
	}
	for i, d := range []string{"/tmp", "/var/tmp"} {
		at := fmt.Sprintf("%s/tmp%d", disk, i)
		if err := errors.Join(os.Mkdir(at, 0o777), os.Chmod(at, 0o777|os.ModeSticky)); err != nil {
			return fail(err)
		}
		c.Bind = append(c.Bind, [2]string{at, d})
	}
	for _, b := range q.Binds {
		c.Bind = append(c.Bind, [2]string{filepath.Join(shared, b[0]), b[1]})
	}
	c.Emit = func(o body.Out) { o.Data = append([]byte(nil), o.Data...); say(said{Out: &o}) }
	c.Started = func(send func(syscall.Signal)) {
		go func() {
			for {
				var s int
				if in.Decode(&s) != nil {
					return
				}
				send(syscall.Signal(s))
			}
		}()
	}
	if c.Net {
		if err := resolver(dir + "/m/etc/resolv.conf"); err != nil {
			return fail(err)
		}
	}
	notes, at := dir+"/m", q.Notes
	for i, o := range q.Own[1:] { // nothing in it: no need for a view
		if l, err := home.List(o); err != nil || l.Err != 0 || len(l.Ents) != 0 {
			continue
		}
		own := fmt.Sprintf("%s/own%d", disk, i)
		if err := os.Mkdir(own, 0o700); err != nil {
			return fail(err)
		}
		if !c.Alone {
			if err := os.Chown(own, c.UID, c.GID); err != nil {
				return fail(err)
			}
		}
		c.Bind = append(c.Bind, [2]string{own, o})
		if body.Under(q.Notes, o) {
			notes, at = own, strings.TrimPrefix(q.Notes, o)
		}
	}
	over := make(chan struct{})
	told := make(chan struct{})
	go func() {
		defer close(told)
		var last []byte
		for on := true; on; {
			select {
			case <-over:
				on = false
			case <-time.After(500 * time.Millisecond):
			}
			if b := small(notes, at); b != nil && !bytes.Equal(b, last) {
				say(said{Notes: b})
				last = b
			}
		}
	}()
	end := v.Run(dir, c)
	close(over)
	<-told
	if end.Why == "" {
		if err := bring(dir+"/m"+q.Own[0], dir+"/u"+q.Own[0], shared+"/0", q.Bring); err != nil {
			return fail(fmt.Errorf("bringing its outputs back: %w", err))
		}
	}
	_, opened, _, _ := v.Seen()
	return end, opened
}

// intel has the kernel start Intel programs with the translator of the
// machine underneath. The kernel opens it now, so it works in any view.
func intel() error {
	with := body.Translator + "/FEX:POC" // looked for in the job's view, with what it needs beside it
	if !body.Here() {
		at := body.Room + "/intel"
		if err := os.MkdirAll(at, 0o755); err != nil {
			return err
		}
		if err := unix.Mount("intel", at, "virtiofs", 0, ""); err != nil {
			return err
		}
		with = at + "/rosetta:CF"
	}
	reg := "/proc/sys/fs/binfmt_misc"
	if err := unix.Mount("binfmt_misc", reg, "binfmt_misc", 0, ""); err != nil {
		return err
	}
	const magic, mask = `\x7fELF\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x3e\x00`, `\xff\xff\xff\xff\xff\xfe\xfe\x00\xff\xff\xff\xff\xff\xff\xff\xff\xfe\xff\xff\xff`
	return os.WriteFile(reg+"/register", []byte(":intel:M::"+magic+":"+mask+":"+with), 0)
}

// resolver makes names resolve as the network this guest is on says. The
// donor's own answer is about the donor.
func resolver(at string) error {
	from := "/proc/net/pnp" // what the kernel was told when it started
	if body.Here() {
		from = body.Room + "/resolv.conf"
	}
	b, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	var out []byte
	for l := range strings.Lines(string(b)) {
		if strings.HasPrefix(l, "nameserver ") && !strings.Contains(l, "0.0.0.0") {
			out = append(out, l...)
		}
	}
	if len(out) == 0 {
		return errors.New("the guest got no network")
	}
	_ = os.Remove(at)
	return os.WriteFile(at, out, 0o644)
}

// small reads a short regular file below root, nil if there is none.
func small(root, p string) []byte {
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil
	}
	defer r.Close()
	p = strings.TrimPrefix(p, "/")
	if st, err := r.Lstat(p); err != nil || !st.Mode().IsRegular() || st.Size() > 64<<10 {
		return nil
	}
	b, _ := r.ReadFile(p)
	return b
}

// bring makes the names that will be collected look in the shared work
// folder as they do here, whatever they are: the worker decides whether that
// keeps the job's promise. What the job never changed is there already.
func bring(work, changed, back string, names []string) error {
	from, err := os.OpenRoot(work)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenRoot(back)
	if err != nil {
		return err
	}
	defer to.Close()
	brought := map[string]string{}
	for _, name := range names {
		name = strings.TrimSuffix(name, "/")
		here, there := matches(from, name), matches(to, name)
		for _, p := range there {
			if _, err := from.Lstat(p); errors.Is(err, fs.ErrNotExist) {
				if err := to.RemoveAll(p); err != nil {
					return err
				}
			}
		}
		for _, p := range here {
			if err := bringOne(from, to, changed, p, brought); err != nil {
				return err
			}
		}
	}
	return nil
}

// matches finds what a declared name means, links themselves included.
func matches(r *os.Root, name string) []string {
	if !strings.ContainsAny(name, "*?[") {
		return []string{name}
	}
	found, _ := fs.Glob(r.FS(), name) // the worker complains of a bad one
	return found
}

func bringOne(from, to *os.Root, changed, p string, brought map[string]string) error {
	fold := strings.ToLower(p) // the disk underneath may not tell these apart
	if o, ok := brought[fold]; ok && o != p {
		return fmt.Errorf("%s and %s differ only in case, which this machine can't keep", o, p)
	}
	brought[fold] = p
	if _, err := os.Lstat(filepath.Join(changed, p)); err != nil {
		return nil
	}
	st, err := from.Lstat(p)
	if err != nil {
		return err
	}
	if old, err := to.Lstat(p); err == nil && !(old.IsDir() && st.IsDir()) {
		if err := to.RemoveAll(p); err != nil {
			return err
		}
	}
	if d := filepath.Dir(p); d != "." {
		if err := to.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	switch {
	case st.IsDir():
		if err := to.MkdirAll(p, 0o755); err != nil {
			return err
		}
		here, err := fs.ReadDir(from.FS(), p)
		if err != nil {
			return err
		}
		there, _ := fs.ReadDir(to.FS(), p)
		for _, e := range there {
			if _, err := from.Lstat(filepath.Join(p, e.Name())); errors.Is(err, fs.ErrNotExist) {
				if err := to.RemoveAll(filepath.Join(p, e.Name())); err != nil {
					return err
				}
			}
		}
		for _, e := range here {
			if err := bringOne(from, to, changed, filepath.Join(p, e.Name()), brought); err != nil {
				return err
			}
		}
		return nil
	case st.Mode().IsRegular():
		r, err := from.Open(p)
		if err != nil {
			return err
		}
		defer r.Close()
		w, err := to.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600|st.Mode().Perm())
		if err != nil {
			return err
		}
		_, err = io.Copy(w, r)
		return errors.Join(err, w.Close())
	case st.Mode()&fs.ModeSymlink != 0:
		l, err := from.Readlink(p)
		if err != nil {
			return err
		}
		return to.Symlink(l, p)
	default: // stands for something that isn't a file, which is all that matters
		return to.Symlink("not a file", p)
	}
}

// newDisk makes an empty file system for guests in a folder of its own.
func newDisk(ctx context.Context, state string) ([]extent, error) {
	if err := os.MkdirAll(state, 0o700); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(state, ".disk-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := f.Truncate(diskSize); err != nil {
		return nil, err
	}
	// No journal, spare copies or reserved room: it never outlives one job.
	mk := exec.CommandContext(ctx, "mkfs.ext4", "-q", "-F", "-m", "0", "-O", "^has_journal,sparse_super2", "-E", "lazy_itable_init=1,nodiscard,num_backup_sb=0,root_owner=0:0", f.Name())
	mk.Env = []string{"PATH=/usr/sbin:/sbin:/usr/bin:/bin"}
	if out, err := mk.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("mkfs.ext4: %w: %s", err, out)
	}
	var es []extent
	for off := int64(0); ; {
		a, err := unix.Seek(int(f.Fd()), off, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			return es, nil
		}
		if err != nil {
			return nil, err
		}
		if off, err = unix.Seek(int(f.Fd()), a, unix.SEEK_HOLE); err != nil {
			return nil, err
		}
		b := make([]byte, off-a)
		if _, err := f.ReadAt(b, a); err != nil {
			return nil, err
		}
		es = append(es, extent{a, b})
	}
}

func clone(string, string) error { return errors.New("a guest here has no disk yet") }

// donorFiles asks the machine underneath, which has or fetches them.
type donorFiles struct {
	c *rpc.Client
}

func (d *donorFiles) List(p string) (*body.Listing, error) {
	l := &body.Listing{}
	return l, d.c.Call("Files.List", p, l)
}

func (d *donorFiles) Fetch(string, int64) (body.Blob, error) {
	return body.Blob{}, syscall.ENOSYS // Place brings whole files
}

func (d *donorFiles) Place(p, sig string) (string, error) {
	var n string
	err := d.c.Call("Files.Place", [2]string{p, sig}, &n)
	return filepath.Join(shared, n), err
}

// measure is what the guest costs the machine underneath: memory it has
// touched, whatever for, and processor time. A sandbox is counted with the
// process around it.
func measure() (u use) {
	if body.Here() {
		return
	}
	var total, free uint64
	b, _ := os.ReadFile("/proc/meminfo")
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) > 1 {
			n, _ := strconv.ParseUint(f[1], 10, 64)
			switch f[0] {
			case "MemTotal:":
				total = n << 10
			case "MemFree:":
				free = n << 10
			}
		}
	}
	u.RAM = total - free
	b, _ = os.ReadFile("/proc/stat")
	line, _, _ := strings.Cut(string(b), "\n")
	for i, f := range strings.Fields(line) {
		if v, _ := strconv.Atoi(f); i > 0 && i != 4 && i != 5 && i < 9 {
			u.CPU += float64(v) / 100
		}
	}
	return
}

func oomKills() int {
	if body.Here() { // these would be the whole machine's
		return 0
	}
	b, _ := os.ReadFile("/proc/vmstat")
	for _, l := range strings.Split(string(b), "\n") {
		if n, ok := strings.CutPrefix(l, "oom_kill "); ok {
			k, _ := strconv.Atoi(n)
			return k
		}
	}
	return 0
}
