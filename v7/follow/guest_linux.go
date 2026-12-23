package follow

import (
	"encoding/gob"
	"fmt"
	"io"
	"net/rpc"
	"os"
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
	end, opened := run(home, q, in, say)
	close(stop)
	u := measure()
	say(said{Use: &u})
	say(said{End: &end, Opened: opened, OOM: oomKills() > 0})
	unix.Sync()
}

func run(home *donorFiles, q begin, in *gob.Decoder, say func(said)) (body.Ending, []string) {
	fail := func(err error) (body.Ending, []string) { return body.Ending{Why: "guest: " + err.Error()}, nil }
	if err := os.MkdirAll(shared, 0o755); err != nil {
		return fail(err)
	}
	if err := unix.Mount("myce", shared, "virtiofs", 0, ""); err != nil {
		return fail(fmt.Errorf("shared folders: %w", err))
	}
	home.shelf = filepath.Join(shared, strconv.Itoa(len(q.Binds)))
	store, err := body.NewStore(body.Room + "/store")
	if err != nil {
		return fail(err)
	}
	dir := body.Room + "/job"
	v, err := body.Mount(dir, dir+"/u", dir+"/w", body.NewCache(home, "donor", store))
	if err != nil {
		return fail(err)
	}
	c := q.Child
	c.Hold = []string{"/tmp", "/var/tmp", "/run"}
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
	end := v.Run(dir, c)
	_, opened, _, _ := v.Seen()
	return end, opened
}

// donorFiles asks the machine underneath, which has or fetches them.
type donorFiles struct {
	c     *rpc.Client
	shelf string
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
	return filepath.Join(d.shelf, n), err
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
