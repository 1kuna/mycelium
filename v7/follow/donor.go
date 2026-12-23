//go:build !windows

package follow

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"debug/elf"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/procenv"
)

// Lend is what this machine gives to jobs that run elsewhere.
type Lend struct {
	Machine  string
	Identity string   // the file it is in, if not the usual
	State    string   // where its identity and what it learned stay
	Open     []string // besides the system: environments, and folders its owner opened to jobs
	Hidden   []string
	Envs     contract.Environments
	Version  string
	Report   func(context.Context, contract.Body) error
	Caller   *Caller // a typed command: it alone is served, with all its user may read
}

type donor struct {
	Lend
	key     string
	tools   env.ToolProbe
	files   sync.Once
	program file
	kernel  file
	freezer file
	mu      sync.Mutex
}

type file struct {
	path, sha string
}

func (f *file) read(p string) {
	b, err := os.ReadFile(p)
	if err == nil {
		sum := sha256.Sum256(b)
		*f = file{p, hex.EncodeToString(sum[:])}
	}
}

func (f *file) ServeHTTP(w http.ResponseWriter, r *http.Request) { http.ServeFile(w, r, f.path) }

// system is where Linux keeps programs and what they need. Nothing personal
// belongs there, and what its owner closed to others stays closed.
var system = []string{"/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc", "/opt", "/var/lib", "/var/cache"}

// empty folders exist everywhere, and what this machine has in them is its
// own business: a guest has its own processes, devices and temporary files.
var empty = []string{"/proc", "/sys", "/dev", "/tmp", "/run", "/var/tmp", "/home", "/root", "/mnt"}

// Serve answers for this machine's tools and environments until ctx ends.
func Serve(ctx context.Context, l Lend) error {
	id, err := body.LoadIdentity(filepath.Join(l.State, cmp.Or(l.Identity, "donor.json")))
	if err != nil {
		return err
	}
	ln, err := id.Listen()
	if err != nil {
		return err
	}
	d := &donor{Lend: l, key: id.Key, tools: env.NativeToolProbe()}
	m := http.NewServeMux()
	m.HandleFunc(routeTools, d.about)
	m.HandleFunc(routePrepare, d.prepare)
	m.HandleFunc(routeRelease, d.release)
	m.HandleFunc(routeList, d.list)
	m.HandleFunc(routeTree, d.tree)
	m.HandleFunc(routeFetch, d.fetch)
	m.HandleFunc(routeMany, d.many)
	m.HandleFunc(routeHot, d.hot)
	m.HandleFunc(routeUsed, d.used)
	m.Handle(routeProgram, &d.program)
	m.Handle(routeKernel, &d.kernel)
	m.Handle(routeFreezer, &d.freezer)
	m.HandleFunc(routeDisk, d.disk)
	if l.Caller != nil {
		l.Caller.spool = l.State
		l.Caller.routes(m)
	}
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		given, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(given), []byte(d.key)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		m.ServeHTTP(w, r)
	})}
	ended := make(chan bool)
	context.AfterFunc(ctx, func() { // whoever just got an answer should have all of it
		short, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_ = srv.Shutdown(short)
		srv.Close()
		close(ended)
	})
	go func() {
		b := contract.Body{Machine: l.Machine, OS: runtime.GOOS, Arch: runtime.GOARCH, Donor: l.Caller == nil, Call: l.Caller != nil, Port: ln.Addr().(*net.TCPAddr).Port, Pin: id.Pin, Key: id.Key}
		if c, err := net.Dial("udp", "192.0.2.1:9"); err == nil { // sends nothing, and says which address leads out
			b.URL = net.JoinHostPort(c.LocalAddr().(*net.UDPAddr).IP.String(), strconv.Itoa(b.Port))
			c.Close()
		}
		for failing := false; ; {
			err := l.Report(ctx, b)
			if err != nil && !failing && ctx.Err() == nil {
				log.Printf("follow: not announced: %v", err)
			}
			failing = err != nil
			select {
			case <-ctx.Done():
				return
			case <-time.After(contract.BodyPeriod):
			}
		}
	}()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-ended
	return nil
}

func ask(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := gob.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<20)).Decode(v); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return false
	}
	return true
}

func answer(w http.ResponseWriter, v any) {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(v); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(b.Bytes())
	_ = http.NewResponseController(w).Flush() // what the handler still has to do is not worth waiting for
}

func (d *donor) about(w http.ResponseWriter, r *http.Request) {
	var q env.ToolCheck
	if !ask(w, r, &q) {
		return
	}
	d.load()
	a := about{Version: d.Version, Base: procenv.Base(os.Environ()), UID: os.Getuid(), GID: os.Getgid(), Uname: uname(), Program: d.program.sha, Kernel: d.kernel.sha, Freezer: d.freezer.sha}
	a.Groups, _ = os.Getgroups()
	a.Tools = d.tools.Versions(r.Context(), q)
	for name := range a.Tools {
		if p := d.where(name); p == "" || !d.open(p) {
			delete(a.Tools, name) // found here, but not for others to read
		}
	}
	answer(w, a)
}

func (d *donor) where(name string) string {
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		if p := filepath.Join(dir, name); d.runs(p) {
			real, _ := filepath.EvalSymlinks(p)
			return real
		}
	}
	return ""
}

func (d *donor) runs(p string) bool {
	st, err := os.Stat(p)
	return err == nil && st.Mode().IsRegular() && st.Mode()&0o111 != 0
}

// static says that a program needs nothing beside itself: it is all there is
// in a guest that has just started.
func static(p string) bool {
	f, err := elf.Open(p)
	if err != nil {
		return true // not for Linux
	}
	defer f.Close()
	return !slices.ContainsFunc(f.Progs, func(s *elf.Prog) bool { return s.Type == elf.PT_INTERP })
}

// load finds what every guest starts from: this program, which can't be
// another version than the donor, and a kernel.
func (d *donor) load() {
	d.files.Do(func() {
		if p, err := os.Executable(); err == nil {
			if !static(p) {
				log.Printf("follow: this program was built with cgo, so no guest can start from it; build it with CGO_ENABLED=0")
				return
			}
			d.program.read(p)
		}
		if runtime.GOOS == "linux" && makesDisks() == "" {
			log.Printf("follow: no guest can start from this machine without mkfs.ext4, which e2fsprogs has")
			return
		}
		d.kernel.read(filepath.Join(d.State, body.Kernel))
		d.freezer.read(filepath.Join(d.State, body.Freezer))
	})
}

// extent is a part of a new disk that isn't zero.
type extent struct {
	Off  int64
	Data []byte
}

// disk answers with an empty file system. It is as large as anyone could need
// and takes only the room that is written to.
func (d *donor) disk(w http.ResponseWriter, r *http.Request) {
	es, err := newDisk(r.Context(), d.State)
	if err != nil {
		log.Printf("follow: no disk for a guest: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	answer(w, es)
}

func (d *donor) prepare(w http.ResponseWriter, r *http.Request) {
	var q prepareAsk
	if !ask(w, r, &q) {
		return
	}
	var out bytes.Buffer
	act, err := d.Envs.Prepare(r.Context(), contract.EnvRequest{Recipe: q.Recipe, Target: q.Target, Isolation: q.Isolation, CacheOnly: q.CacheOnly, SharedHost: true, Lent: true, Logs: &out})
	p := prepared{Key: act.Key, Dir: act.Dir, Env: act.Env, Log: out.String()}
	if err == nil && (act.Overlay != nil || len(act.SidecarOverlays) != 0) {
		act.CloseViews()
		d.Envs.Release(act.Key)
		err = cause("needs_unsupported", "its environment is a layered image, which can't follow a job yet")
	}
	if err != nil {
		p.Err = err.Error()
		var c *contract.CauseError
		if errors.As(err, &c) {
			p.Cause = &c.Cause
		}
	}
	answer(w, p)
}

func (d *donor) release(w http.ResponseWriter, r *http.Request) {
	var keys []string
	if ask(w, r, &keys) {
		d.Envs.Release(keys...)
		answer(w, true)
	}
}

// open reports whether p may be read from elsewhere. Someone on their way to
// an open folder may pass through the ones above it.
func (d *donor) open(p string) bool {
	for _, h := range d.Hidden {
		if body.Under(p, h) {
			return false
		}
	}
	return slices.ContainsFunc(system, func(s string) bool { return body.Under(p, s) }) || d.lent(p)
}

// bare reports whether a folder is shown with nothing in it.
func (d *donor) bare(p string) bool {
	if d.Caller != nil { // all but what the kernel makes up
		return slices.Contains([]string{"/proc", "/sys", "/dev", "/run"}, p)
	}
	return slices.Contains(empty, p) && !d.above(p)
}

func (d *donor) lent(p string) bool {
	return slices.ContainsFunc(d.Open, func(s string) bool { return body.Under(p, s) })
}

func (d *donor) above(p string) bool {
	return slices.ContainsFunc(slices.Concat(system, d.Open), func(s string) bool { return body.Under(s, p) })
}

func (d *donor) list(w http.ResponseWriter, r *http.Request) {
	var p string
	if ask(w, r, &p) {
		answer(w, d.listing(p))
	}
}

// tree is a folder and as much of what is below it as takes no longer to
// look at than the question took to get here.
func (d *donor) tree(w http.ResponseWriter, r *http.Request) {
	var p string
	if !ask(w, r, &p) {
		return
	}
	dirs, until := map[string]*body.Listing{}, time.Now().Add(20*time.Millisecond)
	for next := []string{filepath.Clean(p)}; len(next) > 0 && (len(dirs) == 0 || time.Now().Before(until)); next = next[1:] {
		l := d.listing(next[0])
		dirs[next[0]] = l
		for n, m := range l.Ents {
			if m.Dir() {
				next = append(next, filepath.Join(next[0], n))
			}
		}
	}
	answer(w, dirs)
}

func (d *donor) listing(p string) *body.Listing {
	p = filepath.Clean(p)
	l := &body.Listing{Seq: 1, Ents: map[string]*body.Meta{}}
	if d.bare(p) {
		return l
	}
	if d.Caller == nil && !d.open(p) && !d.above(p) {
		l.Err = 2
		return l
	}
	es, err := os.ReadDir(p)
	if err != nil {
		l.Err = errno(err)
		return l
	}
	for _, e := range es {
		q := filepath.Join(p, e.Name())
		m := body.Lstat(q)
		if m == nil || d.Caller == nil && !d.open(q) && !d.above(q) && m.Link == "" && !slices.Contains(empty, q) {
			continue
		}
		l.Ents[e.Name()] = m
	}
	return l
}

// readable also asks what the owner allows everyone, outside what this
// worker made itself.
func (d *donor) readable(p string, m *body.Meta) bool {
	return m != nil && m.Regular() && (d.Caller != nil || d.open(p) && (d.lent(p) || m.Mode&0o004 != 0))
}

func (d *donor) fetch(w http.ResponseWriter, r *http.Request) {
	var q FetchAsk
	if ask(w, r, &q) {
		answer(w, d.blob(filepath.Clean(q.Path), q.Off))
	}
}

func (d *donor) blob(p string, off int64) (b body.Blob) {
	real, err := filepath.EvalSymlinks(filepath.Dir(p)) // no way round through a link
	if err != nil {
		b.Err = err.Error()
		return
	}
	p = filepath.Join(real, filepath.Base(p))
	m := body.Lstat(p)
	if !d.readable(p, m) {
		b.Err = "not lent: " + p
		return
	}
	f, err := os.Open(p)
	if err != nil {
		b.Err = err.Error()
		return
	}
	defer f.Close()
	b.Data = make([]byte, min(body.Chunk, max(m.Size-off, 0)))
	if _, err := f.ReadAt(b.Data, off); err != nil && err != io.EOF {
		b.Err = err.Error()
	}
	if b.Sig = m.Sig(); body.Lstat(p).Sig() != b.Sig {
		b.Err = "changed while being read: " + p
	}
	return
}

func (d *donor) memory(kind string) string {
	sum := sha256.Sum256([]byte(kind))
	return filepath.Join(d.State, "used", hex.EncodeToString(sum[:])+".json")
}

// many sends whole files one after another.
func (d *donor) many(w http.ResponseWriter, r *http.Request) {
	var q []string
	if !ask(w, r, &q) {
		return
	}
	z, _ := zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	defer z.Close()
	out := gob.NewEncoder(z)
	for i, p := range q {
		for off := int64(0); ; {
			b := d.blob(filepath.Clean(p), off)
			if out.Encode(many{i, b}) != nil {
				return
			}
			if off += int64(len(b.Data)); b.Err != "" || len(b.Data) < body.Chunk {
				break
			}
		}
	}
}

func (d *donor) hot(w http.ResponseWriter, r *http.Request) {
	var q hotAsk
	if !ask(w, r, &q) {
		return
	}
	h := hot{Dirs: map[string]*body.Listing{}}
	var u used
	b, err := os.ReadFile(d.memory(q.Kind))
	fresh := err != nil
	if _ = json.Unmarshal(b, &u); fresh { // a new kind: whatever others needed
		all, _ := filepath.Glob(filepath.Join(d.State, "used", "*.json"))
		for _, p := range all {
			var o used
			b, _ := os.ReadFile(p)
			_ = json.Unmarshal(b, &o)
			u.Files, u.Dirs = append(u.Files, o.Files...), append(u.Dirs, o.Dirs...)
		}
	}
	h.Files = u.Files
	d.whole(q.Roots, &h)
	h.Files = slices.Compact(slices.Sorted(slices.Values(h.Files)))
	way := func(dir string) {
		for ; h.Dirs[dir] == nil; dir = filepath.Dir(dir) {
			h.Dirs[dir] = d.listing(dir)
		}
	}
	for _, p := range h.Files {
		way(filepath.Dir(p))
	}
	for _, p := range u.Dirs {
		way(p)
	}
	if q.Near != "" && d.Caller != nil && fresh { // what it opened before is a better guess
		d.near(q.Near, &h)
	}
	z, _ := zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest))
	_ = gob.NewEncoder(z).Encode(h)
	z.Close()
}

// near adds the project that dir belongs to: its folders, nearest the top
// first, as far as a moment goes, and its files but for large ones.
func (d *donor) near(dir string, h *hot) {
	top := dir
	home, _ := os.UserHomeDir()
	for up := dir; up != "/" && up != home; up = filepath.Dir(up) {
		if body.Lstat(filepath.Join(up, ".git")) != nil {
			top = up
			break
		}
	}
	if top == "/" || top == home {
		return
	}
	until := time.Now().Add(300 * time.Millisecond)
	for next := []string{top}; len(next) > 0 && time.Now().Before(until); next = next[1:] {
		l := h.Dirs[next[0]]
		if l == nil {
			l = d.listing(next[0])
			h.Dirs[next[0]] = l
		}
		for n, m := range l.Ents {
			p := filepath.Join(next[0], n)
			if m.Dir() {
				next = append(next, p)
			} else if m.Regular() && m.Size <= 1<<20 && !(strings.Contains(p, "/.git/objects/") && m.Size > 64<<10) {
				h.Guess = append(h.Guess, p)
			}
		}
	}
}

// whole adds everything in the given environments, and in what they link to
// outside themselves: a program there comes with the folder it belongs to.
func (d *donor) whole(roots []string, h *hot) {
	var walk func(string)
	walk = func(dir string) {
		if h.Dirs[dir] != nil || !d.lent(dir) {
			return
		}
		l := d.listing(dir)
		h.Dirs[dir] = l
		for n, m := range l.Ents {
			p := filepath.Join(dir, n)
			switch {
			case m.Dir():
				walk(p)
			case m.Regular():
				h.Files = append(h.Files, p)
			case m.Link != "":
				to, err := filepath.EvalSymlinks(p)
				if err != nil || slices.ContainsFunc(roots, func(r string) bool { return body.Under(to, r) }) {
					continue
				}
				if up := filepath.Dir(to); filepath.Base(up) == "bin" {
					walk(filepath.Dir(up))
				} else if t := body.Lstat(to); t.Dir() {
					walk(to)
				} else {
					h.Files = append(h.Files, to)
				}
			}
		}
	}
	for _, r := range roots {
		walk(filepath.Clean(r))
	}
}

func (d *donor) used(w http.ResponseWriter, r *http.Request) {
	var q usedAsk
	if !ask(w, r, &q) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	p := d.memory(q.Kind)
	var all used
	b, _ := os.ReadFile(p)
	_ = json.Unmarshal(b, &all)
	all.Files = slices.Compact(slices.Sorted(slices.Values(append(all.Files, q.Used.Files...))))
	all.Files = slices.DeleteFunc(all.Files, func(p string) bool { return !d.readable(p, body.Lstat(p)) })
	all.Dirs = slices.Compact(slices.Sorted(slices.Values(append(all.Dirs, q.Used.Dirs...))))
	b, _ = json.Marshal(all)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err == nil {
		tmp := p + "." + strconv.Itoa(os.Getpid())
		if os.WriteFile(tmp, b, 0o600) == nil {
			_ = os.Rename(tmp, p)
		}
	}
	answer(w, true)
}
