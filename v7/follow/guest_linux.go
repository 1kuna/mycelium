package follow

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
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
	home := &donorFiles{rpc.NewClient(waiting.files), r.shared}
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
	var end body.Ending
	var opened []string
	var err error
	disk := &kernel{device: device}
	go disk.follow(stop)
	if q.Limit != 0 {
		q.Child.Group, err = body.Limit(q.Limit)
	}
	if err == nil {
		if err = r.mount(); err == nil {
			end, opened, err = r.run(home, q, in, say)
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
	say(said{End: &end, Opened: opened, OOM: oomKills() > 0, Limit: body.Limited(q.Child.Group)})
}

const device = "vda"

func (r room) mount() error {
	if err := errors.Join(os.MkdirAll(r.shared, 0o755), os.MkdirAll(r.disk, 0o755)); err != nil {
		return err
	}
	if err := unix.Mount("myce", r.shared, "virtiofs", 0, ""); err != nil {
		return fmt.Errorf("shared folders: %w", err)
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
func (r room) run(home *donorFiles, q begin, in *gob.Decoder, say func(said)) (end body.Ending, opened []string, err error) {
	dir := r.disk + "/job"
	v, err := body.Mount(dir, home)
	if err != nil {
		return end, nil, err
	}
	end, err = r.within(v, dir, home, q, in, say)
	opened, why := v.Seen()
	if why != "" && end.Why == "" {
		end.Why, end.Closed = why, v.Met()
	}
	return end, opened, err
}

func (r room) within(v *body.View, dir string, home *donorFiles, q begin, in *gob.Decoder, say func(said)) (end body.Ending, err error) {
	c := q.Child
	for i, d := range []string{"/tmp", "/var/tmp", "/dev/shm", "/run"} {
		at := fmt.Sprintf("%s/tmp%d", r.disk, i)
		if err := errors.Join(os.MkdirAll(at, 0o777), os.Chmod(at, 0o777|os.ModeSticky)); err != nil {
			return end, err
		}
		c.Bind = append(c.Bind, [2]string{at, d})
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
	}
	notes, at := dir+"/m", q.Notes
	for i, o := range q.Own[1:] { // nothing in it: no need for a view
		if l, err := home.List(o); err != nil || l.Err != 0 || l.Fault != "" || len(l.Ents)+len(l.Closed) != 0 {
			continue
		}
		own := fmt.Sprintf("%s/own%d", r.disk, i)
		if err := errors.Join(os.Mkdir(own, 0o700), os.Chown(own, c.UID, c.GID)); err != nil {
			return end, err
		}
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
	if end.Why == "" {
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

func clone(string, string) error { return errors.New("this machine can't run a guest yet") }

// donorFiles asks the machine underneath, which has or fetches them.
type donorFiles struct {
	c      *rpc.Client
	shared string
}

func (d *donorFiles) List(p string) (*body.Listing, error) {
	l := &body.Listing{}
	return l, d.c.Call("Files.List", p, l)
}

func (d *donorFiles) Place(p, sig string) (string, error) {
	var n string
	err := d.c.Call("Files.Place", [2]string{p, sig}, &n)
	return filepath.Join(d.shared, n), err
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
