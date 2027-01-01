//go:build !windows

package follow

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"debug/elf"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sys/unix"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/procenv"
)

// Lend is what this machine gives to jobs that run elsewhere.
type Lend struct {
	Machine string
	State   string   // where its identity and what it learned stay
	Open    []string // besides the system: environments, and folders its owner opened to jobs
	Hidden  []string
	Tree    string // of environments, whose project wheels only show what was borrowed
	Envs    interface {
		contract.Environments
		Hold(key string) bool // for a use that is already under way
	}
	Version string
	Report  func(context.Context, contract.Body) error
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
	lends   map[string]lends // by the name of each loan
}

// lends is one use of an environment by a job elsewhere.
type lends struct {
	key string
	at  time.Time // when that machine last said so
}

// unsaid is how long a loan lasts without a word. The queue has given up on a
// machine by then, and its jobs have what they need of the environment.
const unsaid = 75 * time.Second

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

// closed folders show nothing: a guest has its own processes, and what is a
// device or another machine's here can't be had elsewhere. A job that looks for
// something in them runs here.
var closed = []string{"/proc", "/sys", "/dev", "/mnt", "/media"}

// StartLending takes recovery holds before returning, so the worker can run
// maintenance while the donor starts and announces itself in the background.
func StartLending(ctx context.Context, l Lend) <-chan error {
	return startLending(ctx, l, unsaid)
}

func startLending(ctx context.Context, l Lend, loanDuration time.Duration) <-chan error {
	drop := func() {}
	if cache, ok := l.Envs.(interface{ HoldLoanRecovery() func() }); ok {
		drop = cache.HoldLoanRecovery()
	}
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- serveWithLoanDuration(ctx, l, loanDuration, sync.OnceFunc(drop))
	}()
	return done
}

func serveWithLoanDuration(ctx context.Context, l Lend, loanDuration time.Duration, dropRecovery func()) error {
	defer dropRecovery()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	id, err := body.LoadIdentity(filepath.Join(l.State, "donor.json"))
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
	m.HandleFunc(routeRenew, d.renew)
	m.HandleFunc(routeList, d.list)
	m.HandleFunc(routeInUse, d.inUse)
	m.HandleFunc(routeFetch, d.fetch)
	m.HandleFunc(routeMany, d.many)
	m.HandleFunc(routeHot, d.hot)
	m.HandleFunc(routeUsed, d.used)
	m.Handle(routeProgram, &d.program)
	m.Handle(routeKernel, &d.kernel)
	m.Handle(routeFreezer, &d.freezer)
	m.HandleFunc(routeDisk, d.disk)
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		given, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(given), []byte(d.key)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		m.ServeHTTP(&whileHeld{ResponseWriter: w, held: func() bool { return d.holds(r.Header.Get(loansHeader)) }}, r)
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
		var recovery *time.Timer
		defer func() {
			if recovery != nil {
				recovery.Stop()
			}
		}()
		b := contract.Body{Machine: l.Machine, OS: runtime.GOOS, Arch: runtime.GOARCH, Port: ln.Addr().(*net.TCPAddr).Port, Pin: id.Pin, Key: id.Key}
		if c, err := net.Dial("udp", "192.0.2.1:9"); err == nil { // sends nothing, and says which address leads out
			b.URL = net.JoinHostPort(c.LocalAddr().(*net.UDPAddr).IP.String(), strconv.Itoa(b.Port))
			c.Close()
		}
		for failing := false; ; {
			err := l.Report(ctx, b)
			if err == nil && recovery == nil {
				recovery = time.AfterFunc(loanDuration, dropRecovery)
			}
			if err != nil && !failing && ctx.Err() == nil {
				log.Printf("follow: not announced: %v", err)
			}
			failing = err != nil
			d.returned(func(_ string, l lends) bool { return time.Since(l.at) > loanDuration })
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

// whileHeld answers a job only as long as the environments it uses are held
// for it. In one that is being cleaned away, every file it needs would look
// like one that never was.
type whileHeld struct {
	http.ResponseWriter
	held func() bool
	told bool
}

func (w *whileHeld) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *whileHeld) Write(b []byte) (int, error) {
	if !w.held() {
		if !w.told {
			w.told = true
			w.WriteHeader(http.StatusGone)
		}
		return 0, errGone
	}
	w.told = true
	return w.ResponseWriter.Write(b)
}

func (d *donor) holds(names string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for name := range strings.SplitSeq(names, ",") {
		if _, ok := d.lends[name]; !ok && name != "" {
			return false
		}
	}
	return true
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
	a := about{Version: d.Version, Base: procenv.Base(os.Environ()), UID: os.Getuid(), GID: os.Getgid(), Program: d.program.sha, Kernel: d.kernel.sha, Freezer: d.freezer.sha}
	var herr, gerr, uerr error
	a.Host, herr = os.Hostname()
	a.Groups, gerr = os.Getgroups()
	a.Umask, uerr = umask()
	if err := errors.Join(herr, gerr, uerr); err != nil {
		log.Printf("follow: nothing is lent while this can't be told: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	a.Tools = d.tools.Versions(r.Context(), q)
	for name := range a.Tools {
		if p := d.where(name); p == "" || !d.open(p) || slices.Contains(served, name) {
			delete(a.Tools, name) // found here, but of no use elsewhere
		}
	}
	answer(w, a)
}

// served are programs that only ask a service of this machine to do things,
// which no guest can reach.
var served = []string{"docker", "docker-compose", "podman", "nerdctl"}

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
		err = unsuited("its environment is a layered image")
	}
	if err == nil && (len(act.HeldKeys) != 1 || act.HeldKeys[0] != act.Key) {
		err = unsuited("its environment cannot be held by a loan")
	}
	if err == nil {
		p.Loan = rand.Text()
		d.mu.Lock()
		d.lend(p.Loan, act.HeldKeys[0])
		d.mu.Unlock()
	}
	if err != nil {
		d.Envs.Release(act.HeldKeys...)
		p.Err = err.Error()
		var c *contract.CauseError
		if errors.As(err, &c) {
			p.Cause = &c.Cause
		}
	}
	answer(w, p)
}

func (d *donor) release(w http.ResponseWriter, r *http.Request) {
	var names []string
	if ask(w, r, &names) {
		d.returned(func(name string, _ lends) bool { return slices.Contains(names, name) })
		answer(w, true)
	}
}

// lend notes a loan of what is held already.
func (d *donor) lend(name, key string) {
	if d.lends == nil {
		d.lends = map[string]lends{}
	}
	d.lends[name] = lends{key, time.Now()}
}

// returned ends the loans that over picks.
func (d *donor) returned(over func(name string, l lends) bool) {
	var keys []string
	d.mu.Lock()
	for name, l := range d.lends {
		if over(name, l) {
			delete(d.lends, name)
			keys = append(keys, l.key)
		}
	}
	d.mu.Unlock()
	if len(keys) != 0 {
		d.Envs.Release(keys...)
	}
}

// renew goes on with loans, those this worker doesn't know included: it may
// have started since. It answers whether all of them are still there to lend.
func (d *donor) renew(w http.ResponseWriter, r *http.Request) {
	var loans []Loan
	if !ask(w, r, &loans) {
		return
	}
	all := true
	d.mu.Lock()
	for _, l := range loans {
		if _, ok := d.lends[l.Name]; ok || d.Envs.Hold(l.Key) {
			d.lend(l.Name, l.Key)
		} else {
			all = false
		}
	}
	d.mu.Unlock()
	answer(w, all)
}

// open reports whether p may be read from elsewhere.
func (d *donor) open(p string) bool {
	return !d.hidden(p) && (d.lent(p) || p == nameServers() || slices.ContainsFunc(system, func(s string) bool { return body.Under(p, s) }))
}

// nameServers is where this machine keeps which server knows the network's names. It is
// public, and any program that looks up a name reads it, even for this machine's own.
func nameServers() string {
	p, _ := filepath.EvalSymlinks("/etc/resolv.conf")
	return p
}

// hidden reports whether no job sees p on this machine either, or does as well
// without: Go's counts of its own use, and systemd's list of users that
// running services made up for themselves, which libc asks about every user it
// doesn't know.
func (d *donor) hidden(p string) bool {
	if in, environment := env.InProjectWheels(d.Tree, p); d.Tree != "" && in {
		return !environment
	}
	return strings.Contains(p+"/", "/go/telemetry/") || body.Under(p, "/run/systemd/userdb") ||
		slices.ContainsFunc(d.Hidden, func(h string) bool { return body.Under(p, h) })
}

// shut reports whether only the names in a folder are told.
func (d *donor) shut(p string) bool {
	return slices.ContainsFunc(closed, func(c string) bool { return body.Under(p, c) }) && !d.lent(p) && !d.above(p)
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

// listing is what a job may know of a folder: everything in it that this user
// could see, so that no program is told that something isn't there when it is.
// What is in a file goes elsewhere only from open folders.
func (d *donor) listing(p string) *body.Listing {
	p = filepath.Clean(p)
	seen := func(q string) bool { return !d.hidden(q) }
	if d.hidden(p) {
		return &body.Listing{Err: int(syscall.ENOENT), Still: true}
	}
	if d.shut(p) {
		return body.Names(p, seen)
	}
	l := body.List(p, func(p string) bool { return d.lent(p) || d.above(p) }, seen)
	l.Still = d.open(p) || p == "/"
	for name, m := range l.Ents {
		q := filepath.Join(p, name)
		if slices.Contains(served, name) && filepath.Base(p) == "bin" {
			delete(l.Ents, name)
			l.Closed = append(l.Closed, name)
		}
		// Nor does a file of an open folder that this user may read and not everyone.
		m.Kept = m.Regular() && !d.readable(q, m) && unix.Access(q, unix.R_OK) == nil
	}
	return l
}

// readable also asks what the owner allows everyone, outside what this
// worker made itself.
func (d *donor) readable(p string, m *body.Meta) bool {
	return m != nil && m.Regular() && d.open(p) && (d.lent(p) || m.Mode&0o004 != 0)
}

// inUse answers body.InUse.
func (d *donor) inUse(w http.ResponseWriter, r *http.Request) {
	var what string
	if !ask(w, r, &what) {
		return
	}
	there, err := body.InUse(what)
	if err != nil {
		log.Printf("follow: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	answer(w, there)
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
	if n, err := f.ReadAt(b.Data, off); n < len(b.Data) {
		b.Data, b.Err = nil, fmt.Sprintf("reading %s at %d: %v", p, off+int64(n), err)
		return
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
	if _ = json.Unmarshal(b, &u); err != nil { // a new kind: whatever others needed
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
	z, _ := zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest))
	_ = gob.NewEncoder(z).Encode(h)
	z.Close()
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
	d.learn(q)
	answer(w, true)
}

func (d *donor) learn(q usedAsk) {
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
}

// umask is this process's own, which Linux tells without changing it.
func umask() (int, error) {
	if runtime.GOOS != "linux" {
		return 0o022, nil
	}
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, err
	}
	_, rest, _ := strings.Cut(string(b), "\nUmask:")
	line, _, _ := strings.Cut(rest, "\n")
	n, err := strconv.ParseInt(strings.TrimSpace(line), 8, 32)
	return int(n), err
}
