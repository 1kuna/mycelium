package follow

import (
	"bufio"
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

// Uname is what this system calls itself.
func Uname() [3]string { return uname() }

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
	waiting.Lock()
	for waiting.files == nil {
		waiting.ready.Wait()
	}
	home := &donorFiles{c: rpc.NewClient(waiting.files)}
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
	end, opened, err := run(home, q, in, say, &last)
	if err != nil {
		end = body.Ending{Why: "guest: " + err.Error()}
	}
	close(stop)
	u := measure()
	say(said{Use: &u})
	last.End, last.Opened, last.OOM = &end, opened, oomKills() > 0
	unix.Sync()
	say(last)
}

const disk = body.Room + "/disk"

// kept is what a guest writes on the disk of a job it puts away.
type kept struct {
	body.Frozen
	Dirs     map[string]*body.Listing
	Own      map[string]string // folders of the job's that are on the disk, and where
	Features []string          // what its processor could do
}

func run(home *donorFiles, q begin, in *gob.Decoder, say func(said), last *said) (end body.Ending, opened []string, err error) {
	if !q.Bare {
		if err := os.MkdirAll(shared, 0o755); err != nil {
			return end, nil, err
		}
		if err := unix.Mount("myce", shared, "virtiofs", 0, ""); err != nil {
			return end, nil, fmt.Errorf("shared folders: %w", err)
		}
	}
	if err := os.MkdirAll(disk, 0o755); err != nil {
		return end, nil, err
	}
	if err := unix.Mount("/dev/vda", disk, "ext4", unix.MS_NOATIME, "nobarrier,noinit_itable"); err != nil {
		return end, nil, fmt.Errorf("its disk: %w", err)
	}
	if q.Intel {
		if err := intel(); err != nil {
			return end, nil, fmt.Errorf("running Intel programs: %w", err)
		}
	}
	var k kept
	if q.Thaw {
		f, err := os.Open(disk + "/kept")
		if err != nil {
			return end, nil, err
		}
		err = gob.NewDecoder(f).Decode(&k)
		f.Close()
		if err != nil {
			return end, nil, err
		}
		have := features()
		for _, f := range k.Features {
			if !slices.Contains(have, f) {
				return end, nil, errors.New("this processor lacks " + f + ", which the program may be using")
			}
		}
	}
	contents, kind := body.Home(home), body.Room+"/store"
	if q.Bare {
		contents, kind = &overSocket{home}, disk+"/store" // there is room on the disk, and it doesn't travel
	}
	store, err := body.NewStore(kind)
	if err != nil {
		return end, nil, err
	}
	cache := body.NewCache(contents, "donor", store)
	for d, l := range k.Dirs { // whatever has changed since, it has seen this
		cache.Learn(d, l)
	}
	dir := disk + "/job"
	v, err := body.Mount(dir, dir+"/u", dir+"/w", cache, q.Typed)
	if err != nil {
		return end, nil, err
	}
	v.Cards = q.Typed
	c := q.Child
	if st, err := os.Stat("/criu"); err == nil && st.IsDir() && q.Freeze {
		c.Freezer, c.Images = "/criu", disk+"/img"
		if err := os.MkdirAll(c.Images, 0o700); err != nil {
			return end, nil, err
		}
	}
	if q.Thaw {
		c.Thaw = &k.Frozen
	}
	for i, d := range []string{"/tmp", "/var/tmp", "/dev/shm", "/run"} {
		if q.Typed && i != 2 { // home's own, like all else
			continue
		}
		at := fmt.Sprintf("%s/tmp%d", disk, i)
		if err := errors.Join(os.MkdirAll(at, 0o777), os.Chmod(at, 0o777|os.ModeSticky)); err != nil {
			return end, nil, err
		}
		c.Bind = append(c.Bind, [2]string{at, d})
	}
	for _, b := range q.Binds {
		c.Bind = append(c.Bind, [2]string{filepath.Join(shared, b[0]), b[1]})
	}
	c.Emit = func(o body.Out) { o.Data = append([]byte(nil), o.Data...); say(said{Out: &o}) }
	c.Stays = func(why string) { say(said{Stays: why}) }
	c.Started = func(send func(syscall.Signal)) {
		say(said{Up: true})
		go func() {
			for {
				var o order
				if in.Decode(&o) != nil {
					return
				}
				switch {
				case o.N < 0: // the time, after a pause
					ts := unix.NsecToTimeval(int64(-o.N))
					_ = unix.Settimeofday(&ts)
				case o.N > 0:
					send(syscall.Signal(o.N))
				}
			}
		}()
	}
	var reached uint64
	if q.Typed { // it has no network, and whoever looks for one gets an answer that counts for nothing
		if err := nowhere(dir + "/m/etc/resolv.conf"); err != nil {
			return end, nil, err
		}
		if reached, err = reaches(); err != nil {
			return end, nil, err
		}
	} else if c.Net {
		if err := resolver(dir + "/m/etc/resolv.conf"); err != nil {
			return end, nil, err
		}
	}
	if k.Own == nil {
		k.Own = map[string]string{}
		for i, o := range q.Own[min(1, len(q.Own)):] { // nothing in it: no need for a view
			if l, err := home.List(o); err != nil || l.Err != 0 || len(l.Ents) != 0 {
				continue
			}
			own := fmt.Sprintf("%s/own%d", disk, i)
			if err := errors.Join(os.Mkdir(own, 0o700), os.Chown(own, c.UID, c.GID)); err != nil {
				return end, nil, err
			}
			k.Own[o] = own
		}
	}
	notes, at := dir+"/m", q.Notes
	for o, own := range k.Own {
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
	end = v.Run(dir, c)
	close(over)
	<-told
	_, opened, _, _ = v.Seen()
	switch {
	case end.Frozen != nil:
		k.Frozen, k.Dirs, k.Features = *end.Frozen, v.Dirs(), features()
		last.Free, err = putAway(v, dir, k)
	case q.Typed:
		if n, err := reaches(); end.Why == "" && (err != nil || n != reached) {
			end.Why = "looks for something that answers only where it was typed, or on the network"
		}
		if end.Why == "" && oomKills() > 0 { // whatever its program made of that, this guest was too small
			end.Why = "ran out of memory on the machine it ran on"
		}
		var reads []body.Read
		reads, opened, _, _ = v.Seen()
		err = sendBack(func(p Part) error { return home.c.Call("Files.Left", p, new(bool)) }, end, opened, sigsOf(reads), func(each func(body.Write, string) error) error {
			return v.HarvestWhole(dir, end.Began, end.Ended, func(w body.Write, at string) error {
				if w.Path == "/etc/resolv.conf" || body.Under(w.Path, "/dev") || body.Under(w.Path, "/run") || body.Under(w.Path, "/proc") || body.Under(w.Path, "/sys") {
					return nil
				}
				return each(w, at)
			})
		})
	case end.Why != "":
	case q.Bare:
		back := disk + "/back"
		if err = os.Mkdir(back, 0o700); err == nil {
			err = bring(dir+"/m"+q.Own[0], dir+"/m"+q.Own[0], back, q.Bring)
		}
		if err == nil {
			w := bufio.NewWriterSize(sender{home.c}, body.Chunk)
			if err = errors.Join(ship(back, w), w.Flush()); err == nil {
				err = home.c.Call("Files.Put", []byte(nil), new(bool))
			}
		}
	default:
		err = bring(dir+"/m"+q.Own[0], dir+"/u"+q.Own[0], shared+"/0", q.Bring)
	}
	if err != nil && end.Frozen == nil {
		err = fmt.Errorf("bringing its outputs back: %w", err)
	}
	return end, opened, err
}

// putAway leaves everything the job was on the disk and lets go of it. It
// answers with the parts of the disk that hold nothing.
func putAway(v *body.View, dir string, k kept) ([]span, error) {
	f, err := os.Create(disk + "/kept")
	if err != nil {
		return nil, err
	}
	if err := errors.Join(gob.NewEncoder(f).Encode(k), f.Close(), v.Leave(dir), os.RemoveAll(disk+"/store")); err != nil {
		return nil, err
	}
	unix.Sync()
	free, err := freeSpans(disk)
	return free, errors.Join(err, unix.Unmount(disk, 0))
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
func features() (fs []string) {
	b, _ := os.ReadFile("/proc/cpuinfo")
	for l := range strings.Lines(string(b)) {
		if k, v, _ := strings.Cut(l, ":"); strings.TrimSpace(k) == "Features" {
			return slices.DeleteFunc(strings.Fields(v), func(f string) bool { return slices.Contains(unused, f) })
		}
	}
	return nil
}

// sender hands on what a job made, piece by piece.
type sender struct{ c *rpc.Client }

func (s sender) Write(b []byte) (int, error) { return len(b), s.c.Call("Files.Put", b, new(bool)) }

// overSocket is a donor whose files come to a guest without shared folders.
type overSocket struct{ d *donorFiles }

func (o *overSocket) List(p string) (*body.Listing, error) { return o.d.List(p) }
func (o *overSocket) Fetch(p string, off int64) (b body.Blob, err error) {
	return b, o.d.c.Call("Files.Fetch", FetchAsk{p, off}, &b)
}

// intel has the kernel start Intel programs with the translator of the
// machine underneath. The kernel opens it now, so it works in any view.
func intel() error {
	at := body.Room + "/intel"
	if err := os.MkdirAll(at, 0o755); err != nil {
		return err
	}
	if err := unix.Mount("intel", at, "virtiofs", 0, ""); err != nil {
		return err
	}
	reg := "/proc/sys/fs/binfmt_misc"
	if err := unix.Mount("binfmt_misc", reg, "binfmt_misc", 0, ""); err != nil {
		return err
	}
	const magic, mask = `\x7fELF\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x3e\x00`, `\xff\xff\xff\xff\xff\xfe\xfe\x00\xff\xff\xff\xff\xff\xff\xff\xff\xfe\xff\xff\xff`
	return os.WriteFile(reg+"/register", []byte(":intel:M::"+magic+":"+mask+":"+at+"/rosetta:CF"), 0)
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

// nowhere names a server that no route leads to.
func nowhere(at string) error {
	_ = os.Remove(at)
	return os.WriteFile(at, []byte("nameserver 192.0.2.1\n"), 0o644)
}

// reaches counts what was sent to where there is no way to, and connections
// that nobody here answered.
func reaches() (n uint64, err error) {
	for at, names := range map[string][]string{
		"/proc/net/snmp":  {"Ip OutNoRoutes", "Tcp AttemptFails", "Udp NoPorts"},
		"/proc/net/snmp6": {"Ip6OutNoRoutes", "Udp6NoPorts"},
	} {
		b, err := os.ReadFile(at)
		if err != nil {
			return 0, err
		}
		var keys []string
		for l := range strings.Lines(string(b)) {
			f := strings.Fields(l)
			switch {
			case len(f) == 2: // a name and its count
				if slices.Contains(names, f[0]) {
					v, _ := strconv.ParseUint(f[1], 10, 64)
					n += v
				}
			case len(keys) == len(f) && keys[0] == f[0]:
				for i, k := range keys {
					if slices.Contains(names, strings.TrimSuffix(f[0], ":")+" "+k) {
						v, _ := strconv.ParseUint(f[i], 10, 64)
						n += v
					}
				}
				keys = nil
			default:
				keys = f
			}
		}
	}
	return n, nil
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
	go func() { pw.CloseWithError(pack(r, saved{}, nil, pw)) }()
	_, err = unpack(pr, to)
	return err
}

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
