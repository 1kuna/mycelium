package follow

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/rpc"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
)

// room is where a guest has what its job needs: the folders that this machine
// shares with it, by number, and a disk of its own.
type room struct{ shared, disk string }

var waiting struct {
	sync.Mutex
	files io.ReadWriteCloser
	ready *sync.Cond
}

func init() { waiting.ready = sync.NewCond(&waiting) }

// InGuest serves one connection of a guest.
func InGuest(c io.ReadWriteCloser) {
	in := gob.NewDecoder(c)
	var h hello
	if in.Decode(&h) != nil { // only a look whether anyone answers
		c.Close()
		return
	}
	if h.Files {
		waiting.Lock()
		waiting.files = c
		waiting.Unlock()
		waiting.ready.Broadcast()
		return
	}
	out := gob.NewEncoder(c)
	var mu sync.Mutex
	say := func(m said) { mu.Lock(); defer mu.Unlock(); _ = out.Encode(m) }
	can, err := features()
	say(said{Can: can})
	if h.Look {
		return
	}
	var q begin
	if err := in.Decode(&q); err != nil {
		say(said{End: &body.Ending{Why: "guest: " + err.Error()}})
		return
	}
	waiting.Lock()
	for waiting.files == nil {
		waiting.ready.Wait()
	}
	r := room{body.Room + "/shared", body.Room + "/disk"}
	home := &donorFiles{c: rpc.NewClient(waiting.files), shared: r.shared}
	waiting.Unlock()
	ts := unix.NsecToTimeval(q.Now)
	_ = unix.Settimeofday(&ts)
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
	last := said{}
	var end body.Ending
	var opened []string
	disk := &kernel{device: device}
	go disk.follow(stop)
	if err == nil {
		q.Child.Group, err = body.Limit(q.Limit)
	}
	if err == nil {
		if err = r.mount(q.Bare); err == nil {
			end, opened, err = r.run(home, q, in, say, &last)
		}
	}
	if err == nil && end.Why == "" {
		end.Why, err = disk.trouble()
	}
	if err != nil {
		end = body.Ending{Why: "guest: " + err.Error()}
	}
	close(stop)
	u := measure()
	say(said{Use: &u})
	last.End, last.Opened = &end, opened
	last.OOM = last.OOM || oomKills() > 0
	last.Limit = body.Limited(q.Child.Group)
	say(last)
}

const device = "vda"

// kept is what a guest writes on the disk of a job it puts away.
type kept struct {
	body.Frozen
	Dirs     map[string]*body.Listing
	Own      map[string]string // folders of the job's that are on the disk, and where
	Features []string          // what its processor could do
	OOM      bool              // it has lost a process to its memory limit
}

func (r room) mount(bare bool) error {
	if err := errors.Join(os.MkdirAll(r.shared, 0o755), os.MkdirAll(r.disk, 0o755)); err != nil {
		return err
	}
	if !bare {
		if err := unix.Mount("myce", r.shared, "virtiofs", 0, ""); err != nil {
			return fmt.Errorf("shared folders: %w", err)
		}
	}
	if err := unix.Mount("/dev/"+device, r.disk, "ext4", unix.MS_NOATIME, "nobarrier,noinit_itable"); err != nil {
		return fmt.Errorf("its disk: %w", err)
	}
	return nil
}

// kernel reads what the kernel says from its first message on. It keeps only
// so many, so someone has to read them while a job runs. Programs hear little
// of a disk that fails: what they wrote is in memory by then, and gets lost
// later.
type kernel struct {
	device string
	mu     sync.Mutex
	f      *os.File
	next   uint64 // the number of the message to come
	why    string // what it said of the disk
	err    error  // why that isn't known
}

// follow reads on until over is closed.
func (k *kernel) follow(over chan struct{}) {
	for {
		_, _ = k.read()
		select {
		case <-over:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// diskTrouble is what the kernel has said of a disk that failed.
func diskTrouble(device string) (string, error) { return (&kernel{device: device}).trouble() }

func (k *kernel) trouble() (string, error) {
	unix.Sync()
	return k.read()
}

func (k *kernel) read() (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.f == nil {
		f, err := os.OpenFile("/dev/kmsg", os.O_RDONLY|unix.O_NONBLOCK, 0)
		if err != nil {
			return "", err
		}
		k.f = f
	}
	for b := make([]byte, 8<<10); k.why == ""; { // one message each time
		n, err := unix.Read(int(k.f.Fd()), b)
		if err == unix.EAGAIN {
			break
		}
		if err == unix.EPIPE || err == unix.EINTR { // the numbers show whether any were dropped
			continue
		}
		if err != nil {
			k.err = err
			break
		}
		head, m, _ := strings.Cut(string(b[:n]), ";")
		if f := strings.Split(head, ","); len(f) > 1 {
			at, err := strconv.ParseUint(f[1], 10, 64)
			if err != nil || at != k.next {
				k.err = errors.New("the kernel said more than could be read, so nobody knows whether the disk failed")
			}
			k.next = at + 1
		}
		if strings.Contains(m, "error") && (strings.Contains(m, "dev "+k.device) || strings.Contains(m, "device "+k.device)) {
			k.why, _, _ = strings.Cut(m, "\n")
		}
	}
	if k.why != "" {
		return k.why, nil
	}
	return "", k.err
}

// run is one job from its first look to what it left. Its result counts only
// if nothing went wrong under it, which is known when all of that is over.
func (r room) run(home *donorFiles, q begin, in *gob.Decoder, say func(said), last *said) (end body.Ending, opened []string, err error) {
	k := kept{Own: map[string]string{}}
	if q.Thaw {
		if k, err = r.wakes(); err != nil {
			return end, nil, err
		}
		last.OOM = k.OOM
	}
	if q.Bare { // there is room on the disk, and it doesn't travel
		home.store = r.disk + "/store"
		if err := os.MkdirAll(home.store, 0o700); err != nil {
			return end, nil, err
		}
	}
	dir := r.disk + "/job"
	v, err := body.Mount(dir, home, k.Dirs)
	if err != nil {
		return end, nil, err
	}
	end, err = r.within(v, dir, home, q, in, say, last, k)
	opened, why := v.Seen()
	if why != "" && end.Why == "" {
		end.Why, end.Closed = why, v.Met()
	}
	return end, opened, err
}

func (r room) within(v *body.View, dir string, home *donorFiles, q begin, in *gob.Decoder, say func(said), last *said, k kept) (end body.Ending, err error) {
	c := q.Child
	if st, err := os.Stat("/criu"); err == nil && st.IsDir() && q.Save {
		c.Freezer, c.Images = "/criu", r.disk+"/img"
		if err := os.MkdirAll(c.Images, 0o700); err != nil {
			return end, err
		}
	}
	if q.Thaw {
		c.Thaw = &k.Frozen
	}
	c.Stays = func(why string) { say(said{Stays: why}) }
	// Each job has its own of these on the machine itself too.
	shm := r.disk + "/shm"
	if err := errors.Join(os.MkdirAll(shm, 0o777), os.Chmod(shm, 0o777|os.ModeSticky)); err != nil {
		return end, err
	}
	c.Bind = append(c.Bind, [2]string{shm, "/dev/shm"})
	c.Own, c.Whole = slices.Clone(q.Own), true
	c.Held = func(f body.Frozen, why string) {
		if why != "" {
			say(said{NoCopy: why})
			return
		}
		k := k
		k.Frozen, k.Dirs, k.OOM = f, v.Dirs(), last.OOM || oomKills() > 0
		m := said{Held: true}
		err := errors.Join(k.write(r.disk), still(r.disk, true))
		if err == nil {
			m.Free, err = freeSpans(r.disk)
		}
		if err != nil {
			_ = still(r.disk, false)
			say(said{NoCopy: "its disk: " + err.Error(), Held: true})
			return
		}
		say(m)
	}
	over := make(chan struct{})
	saved := make(chan error, 1)
	saved <- nil
	if q.Saves != "" {
		s, err := newSaves(r.disk+"/saves", filepath.Join(r.shared, q.Theirs), c.UID, c.GID)
		if err != nil {
			return end, fmt.Errorf("its earlier save: %w", err)
		}
		c.Bind = append(c.Bind, [2]string{r.disk + "/saves", q.Saves})
		<-saved
		go func() { saved <- s.keep(over, v) }()
	}
	c.Emit = func(o body.Out) { o.Data = bytes.Clone(o.Data); say(said{Out: &o}) }
	c.Started = func(send func(syscall.Signal)) {
		say(said{Up: true})
		go func() {
			for {
				var o order
				if in.Decode(&o) != nil {
					return
				}
				if o.Now != 0 {
					ts := unix.NsecToTimeval(o.Now)
					_ = unix.Settimeofday(&ts)
				}
				if o.Freeze {
					send(body.Freeze)
				}
				if o.Copy {
					send(body.Copy)
				}
				if o.Go {
					if err := still(r.disk, false); err != nil {
						say(said{End: &body.Ending{Why: "guest: its disk: " + err.Error()}})
						return
					}
					send(body.Go)
				}
				if o.Signal != 0 {
					send(syscall.Signal(o.Signal))
				}
			}
		}()
	}
	if c.Net {
		if err := resolver(dir + "/m/etc/resolv.conf"); err != nil {
			return end, err
		}
		c.Own = append(c.Own, "/etc/resolv.conf")
	}
	notes, at := dir+"/m", q.Notes
	for i, o := range q.Own[1:] { // nothing in it: no need for a view
		if q.Thaw {
			break
		}
		if l, err := home.List(o); err != nil || l.Err != 0 || l.Fault != "" || len(l.Ents)+len(l.Closed) != 0 {
			continue
		}
		own := fmt.Sprintf("%s/own%d", r.disk, i)
		if err := errors.Join(os.Mkdir(own, 0o700), os.Chown(own, c.UID, c.GID)); err != nil {
			return end, err
		}
		k.Own[o] = own
	}
	for o, own := range k.Own {
		c.Bind = append(c.Bind, [2]string{own, o})
		if body.Under(q.Notes, o) {
			notes, at = own, strings.TrimPrefix(q.Notes, o)
		}
	}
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
	end = v.Run(dir, c)
	close(over)
	<-told
	switch err := <-saved; {
	case errors.Is(err, errNames):
		return body.Ending{Why: "its save: " + err.Error(), Closed: true}, nil
	case err != nil && (end.Code != 0 || end.Signal != 0): // it may have ended for the sake of that save
		return end, fmt.Errorf("its last save: %w", err)
	}
	switch {
	case end.Frozen != nil:
		k.Frozen, k.Dirs, k.OOM = *end.Frozen, v.Dirs(), last.OOM || oomKills() > 0
		last.Free, err = r.putAway(v, dir, k)
		return end, err
	case end.Why != "":
	case q.Bare:
		if err := r.sendBack(home, dir+"/m"+q.Own[0], q.Bring, q.Child.UID); err != nil {
			return end, fmt.Errorf("bringing its outputs back: %w", err)
		}
	default:
		err := bring(dir+"/m"+q.Own[0], dir+"/u"+q.Own[0], r.shared+"/0", q.Bring, q.Child.UID)
		if errors.Is(err, errNames) {
			return body.Ending{Why: err.Error(), Closed: true}, nil
		}
		if err != nil {
			return end, fmt.Errorf("bringing its outputs back: %w", err)
		}
	}
	return end, nil
}

// wakes reads what a job on the disk was, and refuses it when this processor
// can't do what the program may have come to count on.
func (r room) wakes() (k kept, err error) {
	f, err := os.Open(r.disk + "/kept")
	if err != nil {
		return k, err
	}
	defer f.Close()
	if err := gob.NewDecoder(f).Decode(&k); err != nil {
		return k, err
	}
	if k.Own == nil {
		k.Own = map[string]string{}
	}
	have, err := features()
	if err != nil {
		return k, err
	}
	for _, f := range k.Features {
		if !slices.Contains(have, f) {
			return k, errors.New("this processor lacks " + f + ", which the program may be using")
		}
	}
	return k, nil
}

// sendBack hands on what will be collected from a guest that shares no folder.
func (r room) sendBack(home *donorFiles, work string, names []string, uid int) error {
	at := r.disk + "/back"
	if err := os.Mkdir(at, 0o700); err != nil {
		return err
	}
	if err := bring(work, work, at, names, uid); err != nil {
		return err
	}
	w := bufio.NewWriterSize(sender{home.c}, body.Chunk)
	if err := errors.Join(ship(at, w), w.Flush()); err != nil {
		return err
	}
	return home.c.Call("Files.Put", []byte(nil), new(bool))
}

// putAway leaves everything the job was on the disk and lets go of it. It
// answers with the parts of the disk that hold nothing.
func (r room) putAway(v *body.View, dir string, k kept) ([]span, error) {
	if err := errors.Join(k.write(r.disk), v.Leave(dir), os.RemoveAll(r.disk+"/store")); err != nil {
		return nil, err
	}
	unix.Sync()
	free, err := freeSpans(r.disk)
	return free, errors.Join(err, unix.Unmount(r.disk, 0))
}

func (k kept) write(at string) (err error) {
	if k.Features, err = features(); err != nil {
		return err
	}
	f, err := os.Create(at + "/kept")
	if err != nil {
		return err
	}
	return errors.Join(gob.NewEncoder(f).Encode(k), f.Close())
}

// still has everything on a disk, and nothing more go there until it is let go.
func still(at string, on bool) error {
	const freeze, thaw = 0xC0045877, 0xC0045878 // FIFREEZE, FITHAW
	f, err := os.Open(at)
	if err != nil {
		return err
	}
	defer f.Close()
	what := uintptr(thaw)
	if on {
		what = freeze
	}
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), what, 0); e != 0 && (on || e != syscall.EINVAL) { // it wasn't still
		return e
	}
	return nil
}

// freeSpans asks the file system what it doesn't use.
func freeSpans(at string) (free []span, err error) {
	type rec struct {
		Device, Flags                uint32
		Physical, Owner, Offset, Len uint64
		_                            [3]uint64
	}
	const n = 1024 // as many answers as fit in one question
	var q struct {
		In, Out, Count, Entries uint32
		_                       [6]uint64
		Low, High               rec
		Recs                    [n]rec
	}
	f, err := os.Open(at)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	q.Count, q.High = n, rec{Device: 1<<32 - 1, Flags: 1<<32 - 1, Physical: 1<<64 - 1, Owner: 1<<64 - 1, Offset: 1<<64 - 1}
	for {
		const getFSMap, special, nothing, last = 0xC0C0583B, 0x10, 1, 0x4
		if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), getFSMap, uintptr(unsafe.Pointer(&q))); e != 0 {
			return nil, fmt.Errorf("the disk's free space: %w", e)
		}
		if q.Entries == 0 {
			return free, nil
		}
		for _, r := range q.Recs[:q.Entries] {
			if r.Flags&special != 0 && r.Owner == nothing {
				free = append(free, span{int64(r.Physical), int64(r.Len)})
			}
		}
		if q.Low = q.Recs[q.Entries-1]; q.Low.Flags&last != 0 {
			return free, nil
		}
	}
}

// unused are features programs learn of but don't come to depend on: hints,
// finer clocks and waits that the C library leaves to the kernel, a precision
// that has to be switched on, and two ciphers that must be asked for by name.
// Macs and Linux machines differ in all of them, so counting them would mean
// that nothing ever comes back to a Mac.
var unused = []string{"dgh", "ecv", "wfxt", "rpres", "sm3", "sm4"}

// features is what this processor says it can do that a program may depend on.
func features() ([]string, error) {
	b, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return nil, err
	}
	for l := range strings.Lines(string(b)) {
		if k, v, _ := strings.Cut(l, ":"); strings.TrimSpace(k) == "Features" {
			return slices.DeleteFunc(strings.Fields(v), func(f string) bool { return slices.Contains(unused, f) }), nil
		}
	}
	return nil, errors.New("this processor doesn't say what it can do")
}

// sender hands on what a job made, piece by piece.
type sender struct{ c *rpc.Client }

func (s sender) Write(b []byte) (int, error) { return len(b), s.c.Call("Files.Put", b, new(bool)) }

// resolver makes names resolve as the network this guest is on says. The
// donor's own answer is about the donor.
func resolver(at string) error {
	b, err := os.ReadFile("/proc/net/pnp") // what the kernel was told when it started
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

// makesDisks is the program that does, which isn't on every account's PATH.
func makesDisks() string {
	for _, dir := range []string{"/usr/sbin", "/sbin", "/usr/bin", "/bin"} {
		if p := filepath.Join(dir, "mkfs.ext4"); body.Lstat(p) != nil {
			return p
		}
	}
	return ""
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
	mk := exec.CommandContext(ctx, makesDisks(), "-q", "-F", "-m", "0", "-O", "^has_journal,sparse_super2", "-E", "lazy_itable_init=1,nodiscard,num_backup_sb=0,root_owner=0:0", f.Name())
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

// clone copies what a disk holds; the rest of it is as empty as before.
func clone(from, to string) error {
	r, err := os.Open(from)
	if err != nil {
		return err
	}
	defer r.Close()
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(pack(r, saved{}, nil, nil, pw)) }()
	w, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		pr.Close()
		return err
	}
	_, err = unpack(pr, w)
	return errors.Join(err, w.Close())
}

// donorFiles asks the machine underneath, which has or fetches them.
type donorFiles struct {
	c      *rpc.Client
	shared string
	store  string // where files go that are not in a shared folder
	mu     sync.Mutex
	here   map[string]*arrival
}

type arrival struct {
	once sync.Once
	err  error
}

func (d *donorFiles) List(p string) (*body.Listing, error) {
	l := &body.Listing{}
	return l, d.c.Call("Files.List", p, l)
}

func (d *donorFiles) Again(p string) (*body.Listing, error) {
	l := &body.Listing{}
	return l, d.c.Call("Files.Again", p, l)
}

func (d *donorFiles) Listens(port string) (there bool, err error) {
	return there, d.c.Call("Files.Listens", port, &there)
}

func (d *donorFiles) Place(p, sig string) (string, error) {
	if d.store != "" {
		return d.fetch(p, sig)
	}
	var n string
	err := d.c.Call("Files.Place", [2]string{p, sig}, &n)
	return filepath.Join(d.shared, n), err
}

// fetch brings a whole file over the socket, once.
func (d *donorFiles) fetch(p, sig string) (string, error) {
	sum := sha256.Sum256([]byte(p + "\x00" + sig))
	at := filepath.Join(d.store, hex.EncodeToString(sum[:]))
	d.mu.Lock()
	if d.here == nil {
		d.here = map[string]*arrival{}
	}
	a := d.here[at]
	if a == nil {
		a = &arrival{}
		d.here[at] = a
	}
	d.mu.Unlock()
	a.once.Do(func() { a.err = d.bring(p, sig, at) })
	return at, a.err
}

func (d *donorFiles) bring(p, sig, at string) error {
	w, err := os.OpenFile(at, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer w.Close()
	for off := int64(0); ; {
		var b body.Blob
		if err := d.c.Call("Files.Fetch", FetchAsk{p, off}, &b); err != nil {
			return err
		}
		switch {
		case b.Err != "":
			return errors.New(b.Err)
		case b.Sig != sig && b.Sig != body.Fixed:
			return fmt.Errorf("changed on the machine it comes from: %s", p)
		}
		if _, err := w.Write(b.Data); err != nil {
			return err
		}
		if off += int64(len(b.Data)); len(b.Data) < body.Chunk {
			if size, ok := body.SizeIn(sig); !ok || off != size {
				return fmt.Errorf("%d bytes came of %s, which has %d", off, p, size)
			}
			return w.Close()
		}
	}
}

// measure is what the guest costs the machine underneath: memory it has
// touched, whatever for, and processor time.
func measure() (u use) {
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
	b, _ := os.ReadFile("/proc/vmstat")
	for _, l := range strings.Split(string(b), "\n") {
		if n, ok := strings.CutPrefix(l, "oom_kill "); ok {
			k, _ := strconv.Atoi(n)
			return k
		}
	}
	return 0
}
