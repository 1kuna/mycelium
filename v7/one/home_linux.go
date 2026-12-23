package one

import (
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/rpc"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// home is one command. Its files are the only truth: a child that runs
// elsewhere sees them as they stood when it started, and what it wrote is
// accepted only if everything it read is still the same when it ends.
type home struct {
	mu      sync.Mutex
	commit  sync.Mutex
	places  int // children that may run here at once
	used    int
	queue   []*child
	bodies  map[*worker]bool
	nextT   int64
	running map[int64]*child
	mem     memory
	here    map[string]time.Time // when the oldest of this kind under way here began
	nhere   map[string]int
	tr      *tracer
	tree    *tree
	root    string
	t0      time.Time
	log     []event
	last    time.Time
	loud    bool // someone is watching: say what joins and leaves
	name    string
}

// memory is what earlier commands in this folder taught.
type memory struct {
	Kinds map[string]*kindStat
	Over  time.Duration   // measured cost of sending a child away
	Hot   map[string]bool // what children read; folders end in /
}

type kindStat struct {
	Mean   time.Duration
	N      int
	Starts bool // turned out to start others
	Balks  int  // times in a row it could not be done elsewhere
}

type event struct {
	Kind, Where, End   string
	Queued, Start, Fin float64
	RunMS              float64 `json:",omitempty"`
	SetupMS, SaveMS    float64 `json:",omitempty"`
	KB                 int64   `json:",omitempty"`
	Opened             int     `json:",omitempty"`
}

type worker struct {
	name   string
	places int
	idle   []chan *child
	heard  time.Time
	gone   bool
	joined bool
	done   chan struct{}
	mu     sync.Mutex // known and seq
	known  map[string]*seen
	seq    int64
	conns  []io.Closer
}

// child is one process the command started that has to wait its turn.
type child struct {
	body.Child
	pid           int
	path, kind    string
	stay          bool // must run here
	starter       bool // only the tracing thread touches this
	aside         bool // told to become the stand-in
	parked        chan struct{}
	gone          chan struct{} // its process has ended
	on            *worker       // nil: here, or waiting
	task          int64
	over          bool
	queued, start time.Time
}

func (h *home) say(f string, a ...any) { fmt.Fprintf(os.Stderr, "myce: "+f+"\n", a...) }

// fatal ends the command loudly: something happened after which going on
// could give a silently different result.
func (h *home) fatal(f string, a ...any) {
	h.say(f+"; run the command without myce", a...)
	if h.tr.root != 0 {
		_ = syscall.Kill(h.tr.root, syscall.SIGKILL)
	}
	os.Exit(125)
}

func (h *home) since(t time.Time) float64 { return float64(t.Sub(h.t0).Microseconds()) / 1e6 }

func (h *home) note(c *child, end string, r *Result) {
	e := event{Kind: c.kind, Where: "home", End: end, Queued: h.since(c.queued), Start: h.since(c.start), Fin: h.since(time.Now())}
	if c.on != nil {
		e.Where = c.on.name
	}
	if r != nil {
		e.SetupMS, e.SaveMS, e.KB, e.Opened = float64(r.SetupNS)/1e6, float64(r.SaveNS)/1e6, r.Moved>>10, len(r.Opened)
		e.RunMS = float64(r.Ending.Ended-r.Ending.Began) / 1e6
	}
	h.log = append(h.log, e)
}

func (h *home) stat(kind string) *kindStat {
	s := h.mem.Kinds[kind]
	if s == nil {
		s = &kindStat{}
		h.mem.Kinds[kind] = s
	}
	return s
}

func (s *kindStat) took(d time.Duration) {
	s.N++
	s.Mean += (d - s.Mean) / time.Duration(min(s.N, 8))
}

// worth says a child is expected to run longer than sending it costs. The
// first of every kind runs here, so tiny ones never leave; one still running
// says how long at least.
func (h *home) worth(c *child) bool {
	if fixedPlaces == 0 {
		return !c.stay
	}
	s := h.stat(c.kind)
	if c.stay || s.Starts || s.Balks >= 2 {
		return false
	}
	return s.N > 0 && s.Mean > h.mem.Over || h.nhere[c.kind] > 0 && time.Since(h.here[c.kind]) > h.mem.Over
}

// add queues a child. h.mu is not held.
func (h *home) add(c *child) {
	h.mu.Lock()
	defer h.mu.Unlock()
	c.queued = time.Now()
	if c.over {
		return
	}
	h.queue = append(h.queue, c)
	h.match()
}

// match gives waiting children to free places: here first, since sending
// costs something.
func (h *home) match() {
	for len(h.queue) > 0 && h.used < h.places {
		c := h.queue[0]
		h.queue = h.queue[1:]
		h.goHome(c)
	}
	for i := 0; i < len(h.queue); {
		c := h.queue[i]
		var best *worker
		if h.worth(c) {
			for w := range h.bodies {
				if len(w.idle) > 0 && (best == nil || len(w.idle) > len(best.idle)) {
					best = w
				}
			}
		}
		if best == nil {
			i++
			continue
		}
		h.queue = append(h.queue[:i:i], h.queue[i+1:]...)
		ch := best.idle[0]
		best.idle = best.idle[1:]
		h.nextT++
		c.task, c.on, c.start = h.nextT, best, time.Now()
		h.running[c.task] = c
		if !c.aside {
			c.aside = true
			h.tr.do(func() { h.tr.standAside(c) })
		}
		ch <- c
	}
}

func (h *home) goHome(c *child) {
	h.used++
	c.on, c.start = nil, time.Now()
	if h.nhere[c.kind]++; h.nhere[c.kind] == 1 {
		h.here[c.kind] = c.start
	}
	if c.aside {
		go func() {
			if c.standing() {
				h.tr.do(func() { h.tr.comeBack(c) })
			}
		}()
		return
	}
	h.tr.do(func() { h.tr.resume(c.pid) })
}

// standing waits until the stand-in is in place, or false if it never will be.
func (c *child) standing() bool {
	select {
	case <-c.parked:
		return true
	case <-c.gone:
		return false
	}
}

// ended is told when a child's process is gone, wherever its work was done.
func (h *home) ended(c *child) {
	close(c.gone)
	h.mu.Lock()
	defer h.mu.Unlock()
	if c.over {
		return // its result came from elsewhere
	}
	c.over = true
	if i := slices.Index(h.queue, c); i >= 0 {
		h.queue = slices.Delete(h.queue, i, i+1) // killed while it waited
		return
	}
	if c.on != nil {
		delete(h.running, c.task) // killed here: nobody wants its result
		return
	}
	if c.start.IsZero() {
		return
	}
	h.nhere[c.kind]--
	h.stat(c.kind).took(time.Since(c.start))
	h.note(c, "ok", nil)
	h.release()
}

// starts is told when a child turned out to start others.
func (h *home) starts(c *child) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stat(c.kind).Starts = true
	h.nhere[c.kind]--
	h.note(c, "starts others", nil)
	h.release()
}

func (h *home) release() {
	h.last = time.Now()
	h.used--
	h.match()
}

// tend looks after what no event announces: how much of this machine others
// leave free, stand-ins that were sent a signal, silent computers, and
// children that wait for each other.
func (h *home) tend() {
	cpus := myCPUs()
	busy, total := cpuTicks(cpus)
	mine, others, n := h.tr.cpu(), 0.0, 0
	stuck := mine
	patience := 2 * time.Second
	if fixedPlaces == 0 {
		patience *= 5 // the computers still have to join
	}
	for range time.Tick(20 * time.Millisecond) {
		n++
		h.mu.Lock()
		if len(h.queue) > 0 {
			h.match()
		}
		h.mu.Unlock()
		if n%5 == 0 {
			h.tr.do(func() {
				for _, c := range h.tr.signalled() {
					go h.recall(c)
				}
			})
		}
		if n%12 == 0 {
			h.mu.Lock()
			for w := range h.bodies {
				if time.Since(w.heard) > 3*time.Second {
					go h.lose(w)
				}
			}
			h.mu.Unlock()
		}
		if n%50 != 0 {
			continue
		}
		b, t := cpuTicks(cpus)
		m := h.tr.cpu()
		if d := float64(t - total); d > 0 {
			o := (float64(b-busy) - float64(max(m-mine, 0))) / d * float64(len(cpus))
			others += (max(o, 0) - others) / 4
		}
		busy, total, mine = b, t, m
		h.mu.Lock()
		if fixedPlaces < 0 {
			// The rest belongs to whoever else is working here; half is ours
			// in any case, as it would be without myce.
			h.places = max(int(float64(len(cpus))-others+0.5), (len(cpus)+1)/2)
		}
		if len(h.queue) > 0 && h.used >= h.places && len(h.running) == 0 && m-stuck < 2 && time.Since(h.last) > patience {
			c := h.queue[0]
			h.queue = h.queue[1:]
			h.goHome(c)
			h.last = time.Now()
		} else {
			h.match()
		}
		stuck = m
		h.mu.Unlock()
	}
}

// recall brings a child back because someone here sent it a signal: only as
// a real process can it take it as it would have.
func (h *home) recall(c *child) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c.over {
		return
	}
	if i := slices.Index(h.queue, c); i >= 0 {
		h.queue = slices.Delete(h.queue, i, i+1)
	} else if c.on == nil || h.running[c.task] != c {
		return
	}
	delete(h.running, c.task)
	h.note(c, "recalled", nil)
	h.goHome(c)
}

func (h *home) lose(w *worker) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if w.gone {
		return
	}
	w.gone = true
	close(w.done)
	delete(h.bodies, w)
	for id, c := range h.running {
		if c.on == w {
			delete(h.running, id)
			h.note(c, "lost", nil)
			h.queue = append([]*child{c}, h.queue...)
		}
	}
	if !w.joined {
		return
	}
	h.log = append(h.log, event{Kind: "-" + w.name, Start: h.since(time.Now())})
	if h.loud && w.joined {
		h.say("%s left, its work is starting again elsewhere\r", w.name)
	}
	for _, c := range w.conns {
		go c.Close()
	}
	h.match()
}

// --- what a body may ask ---

type api struct {
	h *home
	w *worker
}

func (a *api) hear() error {
	a.h.mu.Lock()
	defer a.h.mu.Unlock()
	if a.w.gone {
		return errors.New("given up for lost; join again")
	}
	a.w.heard = time.Now()
	return nil
}

func (a *api) Join(q Hello, r *Welcome) error {
	r.Name, r.UID, r.GID = a.h.name, os.Getuid(), os.Getgid()
	r.Groups, _ = os.Getgroups()
	var u unix.Utsname
	_ = unix.Uname(&u)
	r.Uname = [3]string{unix.ByteSliceToString(u.Nodename[:]), unix.ByteSliceToString(u.Release[:]), unix.ByteSliceToString(u.Version[:])}
	a.h.mu.Lock()
	defer a.h.mu.Unlock()
	a.w.places, a.w.heard, a.w.joined = q.Places, time.Now(), true
	a.h.bodies[a.w] = true
	a.h.log = append(a.h.log, event{Kind: "+" + a.w.name, Start: a.h.since(time.Now())})
	if a.h.loud {
		a.h.say("%s joined, %d more CPUs\r", a.w.name, q.Places)
	}
	return nil
}

func (a *api) Ping(_ int, now *int64) error {
	*now = time.Now().UnixNano()
	return a.hear()
}

func (a *api) Next(_ int, t *Task) error {
	if err := a.hear(); err != nil {
		return err
	}
	ch := make(chan *child, 1)
	a.h.mu.Lock()
	a.w.idle = append(a.w.idle, ch)
	a.h.match()
	a.h.mu.Unlock()
	var c *child
	select {
	case c = <-ch:
	case <-a.w.done:
		return errors.New("gone")
	}
	*t = Task{ID: c.task, Child: c.Child}
	t.Dirs, t.Seqs = a.h.refresh(a.w)
	return nil
}

// tell is folder d for one computer: what it doesn't know yet. w.mu is held.
func (h *home) tell(w *worker, d string, room int, fresh bool) *body.Listing {
	s := w.known[d]
	if fresh {
		s = nil
	}
	along := ridesAlong(d, h.root)
	l, at := h.tree.look(d, s, func(p string, m *body.Meta) {
		if along && m.Regular() && m.Size <= 16<<10 && int(m.Size) <= room && !private(p) {
			sig := m.Sig()
			if b, err := os.ReadFile(p); err == nil && body.Lstat(p).Sig() == sig {
				m.Data, m.Has = b, true
				room -= len(b)
			}
		}
	})
	if l == nil {
		s.at = at
		return nil
	}
	w.seq++
	l.Seq = w.seq
	w.known[d] = &seen{l.Seq, at}
	return l
}

// refresh returns the folders this computer has seen that are different now.
func (h *home) refresh(w *worker) (map[string]*body.Listing, map[string]int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	out, seqs := map[string]*body.Listing{}, map[string]int64{}
	for d := range w.known {
		if l := h.tell(w, d, 1<<20, false); l != nil {
			out[d] = l
			seqs[d] = l.Seq
		}
	}
	return out, seqs
}

func (a *api) List(d string, l *body.Listing) error {
	if err := a.hear(); err != nil {
		return err
	}
	a.w.mu.Lock()
	defer a.w.mu.Unlock()
	*l = *a.h.tell(a.w, d, 1<<20, true)
	return nil
}

func (a *api) Fetch(q FetchMsg, b *body.Blob) error {
	if err := a.hear(); err != nil {
		return err
	}
	fail := func(err error) error { b.Err = err.Error(); return nil }
	m := body.Lstat(q.Path)
	if m == nil || !m.Regular() {
		return fail(errors.New("not a file: " + q.Path))
	}
	f, err := os.Open(q.Path)
	if err != nil {
		return fail(err)
	}
	defer f.Close()
	b.Data = make([]byte, min(body.Chunk, max(m.Size-q.Off, 0)))
	if _, err := f.ReadAt(b.Data, q.Off); err != nil && err != io.EOF {
		return fail(err)
	}
	if b.Sig = m.Sig(); body.Lstat(q.Path).Sig() != b.Sig {
		return fail(errors.New("changed while being read: " + q.Path))
	}
	return nil
}

func (a *api) Warm(_ int, t *Hot) error {
	t.Dirs = map[string]*body.Listing{}
	a.h.mu.Lock()
	var ps []string
	for p := range a.h.mem.Hot {
		ps = append(ps, p)
	}
	a.h.mu.Unlock()
	a.w.mu.Lock()
	defer a.w.mu.Unlock()
	for _, p := range ps {
		if d := filepath.Clean(p); strings.HasSuffix(p, "/") {
			if m := body.Lstat(d); m != nil && m.Dir() {
				t.Dirs[d] = a.h.tell(a.w, d, 0, true)
			}
		} else if !private(p) {
			t.Files = append(t.Files, p)
		}
	}
	return nil
}

func (a *api) Done(r Result, ap *Applied) error {
	if err := a.hear(); err != nil {
		return err
	}
	h := a.h
	h.commit.Lock()
	defer h.commit.Unlock()
	h.mu.Lock()
	c := h.running[r.Task]
	delete(h.running, r.Task)
	h.last = time.Now()
	if c == nil || c.over {
		h.mu.Unlock()
		return errNotYours
	}
	for _, x := range r.Reads {
		h.mem.Hot[strings.TrimSuffix(filepath.Dir(x.Path), "/")+"/"] = true
	}
	for _, p := range r.Opened {
		h.mem.Hot[p] = true
	}
	h.mu.Unlock()
	why := r.Ending.Why
	if why == "" && r.Ending.Code != 0 {
		// Only a clean success comes back from away; anything else is
		// settled here.
		why = fmt.Sprintf("exit %d", r.Ending.Code)
		for _, o := range r.Out {
			why += " | " + string(o.Data[:min(len(o.Data), 200)])
		}
	}
	balk := why != ""
	if why == "" {
		why = stale(r.Reads)
	}
	var dates map[string]int64
	if why == "" {
		if !c.standing() {
			return errNotYours
		}
		var err error
		if dates, err = apply(r.Writes); err != nil {
			why = "saving: " + err.Error()
		}
	}
	h.mu.Lock()
	s := h.stat(c.kind)
	if why != "" {
		if balk {
			s.Balks++
		}
		h.note(c, "again: "+why, &r)
		c.stay, c.on = true, nil
		if c.over {
			h.mu.Unlock()
			return nil
		}
		h.queue = append([]*child{c}, h.queue...)
		h.match()
		h.mu.Unlock()
		return nil
	}
	c.over = true
	s.Balks = 0
	run := time.Duration(r.Ending.Ended - r.Ending.Began)
	s.took(run)
	if o := time.Since(c.start) - run; r.Moved < 1<<20 { // trips that carried tools say little
		h.mem.Over += (o - h.mem.Over) / 8
	}
	h.note(c, "ok", &r)
	h.mu.Unlock()
	ap.Sigs = map[string]string{}
	for _, w := range r.Writes {
		// Its date shows whether anyone has touched the file since.
		if m := body.Lstat(w.Path); w.Kind == 'f' && m != nil && m.Mtime == dates[w.Path] && m.Size == int64(len(w.Data)) {
			ap.Sigs[w.Path] = m.Sig()
		}
	}
	go func() {
		err := print(c.pid, r.Out)
		if err == unix.EPIPE {
			_ = syscall.Kill(c.pid, syscall.SIGPIPE) // as it would have met writing here
		} else if err != nil && err != unix.ESRCH {
			h.fatal("could not show the output of %s: %v", c.path, err)
		}
		h.tr.do(func() { h.tr.exit(c, r.Ending.Code) })
	}()
	return nil
}

// stale names something a child read that is not what it was.
func stale(rs []body.Read) string {
	for _, r := range rs {
		if strings.HasPrefix(r.Sig, "n") {
			es, _ := os.ReadDir(r.Path)
			var ns []string
			for _, e := range es {
				ns = append(ns, e.Name())
			}
			if body.NamesSig(ns) != r.Sig {
				return "folder changed: " + r.Path
			}
		} else if body.Lstat(r.Path).Sig() != r.Sig {
			return "changed: " + r.Path
		}
	}
	return ""
}

// apply makes a child's changes here and returns the date each file got.
func apply(ws []body.Write) (map[string]int64, error) {
	dates := map[string]int64{}
	slices.SortStableFunc(ws, func(a, b body.Write) int { return strings.Compare(a.Path, b.Path) })
	now := time.Now().UnixNano()
	for _, w := range ws {
		var err error
		switch w.Kind {
		case 'x':
			err = os.RemoveAll(w.Path)
		case 'o', 'd':
			if w.Kind == 'o' {
				err = os.RemoveAll(w.Path)
			}
			if m := body.Lstat(w.Path); err == nil && (m == nil || !m.Dir()) {
				if m != nil {
					os.Remove(w.Path)
				}
				err = os.Mkdir(w.Path, 0o700)
			}
			if m := body.Lstat(w.Path); err == nil && m != nil && m.Mode&0o7777 != w.Mode&0o7777 {
				err = syscall.Chmod(w.Path, w.Mode&0o7777)
			}
		case 'l':
			os.Remove(w.Path)
			err = os.Symlink(w.Link, w.Path)
		case 'f':
			dates[w.Path] = w.Mtime
			if w.Age >= 0 {
				dates[w.Path] = now - w.Age
			}
			err = put(w, dates[w.Path])
		}
		if err != nil {
			return nil, err
		}
	}
	return dates, nil
}

func put(w body.Write, date int64) error {
	at := time.Unix(0, date)
	if m := body.Lstat(w.Path); m != nil && m.Regular() && m.Nlink > 1 {
		// The file has another name, which must keep showing the same file.
		if err := os.WriteFile(w.Path, w.Data, 0o600); err != nil {
			return err
		}
		return errors.Join(syscall.Chmod(w.Path, w.Mode&0o7777), os.Chtimes(w.Path, at, at))
	}
	tmp := filepath.Join(filepath.Dir(w.Path), ".myce-"+strconv.Itoa(os.Getpid())+"-"+strconv.FormatInt(date, 36))
	err := os.WriteFile(tmp, w.Data, 0o600)
	if err == nil {
		err = syscall.Chmod(tmp, w.Mode&0o7777)
	}
	if err == nil {
		err = os.Chtimes(tmp, at, at)
	}
	if err == nil {
		err = os.Rename(tmp, w.Path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}

// ridesAlong says small files in d may be sent before anything opens them:
// only ordinary project and system files.
func ridesAlong(d, root string) bool { return body.Under(d, root) || body.Under(d, "/usr") }

// private says a file may hold something its owner would not want sent
// unless the command itself opens it.
func private(p string) bool {
	if strings.Contains(p, "/.") {
		return true
	}
	n := strings.ToLower(filepath.Base(p))
	for _, s := range []string{"secret", "credential", "password", "token", "id_rsa", "id_ed25519"} {
		if strings.Contains(n, s) && !body.Under(p, "/usr") {
			return true
		}
	}
	switch filepath.Ext(n) {
	case ".pem", ".key", ".p12", ".pfx", ".env", ".keychain", ".kdbx":
		return !body.Under(p, "/usr")
	}
	return false
}

// --- finding bodies ---

// seek attaches every computer the queue names, now and whenever one comes.
func (h *home) seek(ctx context.Context, c *client.Client, self string) {
	var mu sync.Mutex
	offered := map[string]contract.Body{}
	trying := map[string]bool{}
	id := func(b contract.Body) string { return b.Machine + b.Pin }
	path := "/api/bodies"
	for ctx.Err() == nil {
		var bs contract.Bodies
		if err := c.Call(ctx, http.MethodGet, path, nil, &bs); err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(contract.BodyPeriod):
			}
			continue
		}
		path = fmt.Sprintf("/api/bodies?after=%d", bs.Version) // answers at the next change
		h.mu.Lock()
		for w := range h.bodies {
			if slices.Contains(bs.Removed, w.name) {
				go h.lose(w)
			}
		}
		h.mu.Unlock()
		mu.Lock()
		clear(offered)
		for _, b := range bs.Bodies {
			if b.OS != "linux" || b.Arch != runtime.GOARCH || b.Places <= 0 || only != nil && !slices.Contains(only, b.Machine) {
				continue
			}
			offered[id(b)] = b
			if trying[id(b)] {
				continue
			}
			trying[id(b)] = true
			go func() {
				for {
					err := h.attach(ctx, b, self)
					h.mu.Lock()
					h.log = append(h.log, event{Kind: "!" + b.Machine, Start: h.since(time.Now()), End: fmt.Sprint(err)})
					h.mu.Unlock()
					select {
					case <-ctx.Done():
						return
					case <-time.After(contract.BodyPeriod):
					}
					mu.Lock()
					if _, still := offered[id(b)]; !still {
						delete(trying, id(b))
						mu.Unlock()
						return
					}
					mu.Unlock()
				}
			}()
		}
		mu.Unlock()
	}
}

// attach works with one body until it is lost.
func (h *home) attach(ctx context.Context, b contract.Body, self string) error {
	run := fmt.Sprintf("%s-%d-%d", h.name, os.Getpid(), time.Now().UnixNano())
	w := &worker{name: b.Machine, heard: time.Now(), done: make(chan struct{}), known: map[string]*seen{}}
	defer h.lose(w)
	s := rpc.NewServer()
	if err := s.RegisterName("H", &api{h, w}); err != nil {
		return err
	}
	var conns []io.ReadWriteCloser
	for _, bulk := range []bool{false, true} {
		c, err := body.Dial(ctx, b, self)
		if err != nil {
			return err
		}
		defer c.Close()
		w.conns = append(w.conns, c)
		if err := gob.NewEncoder(c).Encode(AttachMsg{Run: run, Bulk: bulk}); err != nil {
			return err
		}
		conns = append(conns, c)
	}
	z, err := squeeze(conns[1])
	if err != nil {
		return err
	}
	over := make(chan struct{}, 2)
	go func() { s.ServeConn(conns[0]); over <- struct{}{} }()
	go func() { s.ServeConn(z); over <- struct{}{} }()
	<-over
	return nil
}

// --- the command itself ---

// For measuring: how many children run here at once, and which computers
// may take part. With no places here, everything that can leave does.
var (
	fixedPlaces = places(os.Getenv("MYCE_ONE_PLACES"))
	only        = names(os.Getenv("MYCE_ONE_ONLY"))
)

func places(s string) int {
	if n, err := strconv.Atoi(s); err == nil {
		return n
	}
	return -1
}

func names(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}

// Run runs a command over all attached computers and returns its exit code.
// Without any, or with none reachable, it simply runs here.
func Run(args []string) (int, error) {
	path, err := exec.LookPath(args[0])
	if err != nil {
		return 127, err
	}
	c, err := client.New(client.Config{Queue: os.Getenv(contract.EnvQueue), Token: os.Getenv(contract.EnvToken), RetryOutput: io.Discard})
	if err != nil {
		c, err = client.Resolve("", client.Config{RetryOutput: io.Discard})
	}
	if err != nil {
		return 126, syscall.Exec(path, args, os.Environ()) // nothing is attached
	}
	os.Unsetenv(contract.EnvToken) // no program needs it, and bodies must not see it
	cwd, err := os.Getwd()
	if err != nil {
		return 126, err
	}
	h := &home{bodies: map[*worker]bool{}, running: map[int64]*child{}, here: map[string]time.Time{}, nhere: map[string]int{},
		root: cwd, t0: time.Now(), last: time.Now(), tree: newTree(), places: len(myCPUs())}
	if fixedPlaces >= 0 {
		h.places = fixedPlaces
	}
	_, err = unix.IoctlGetTermios(2, unix.TCGETS)
	h.loud = err == nil
	id, _ := os.ReadFile("/etc/machine-id")
	h.name = strings.TrimSpace(string(id))
	if h.name == "" {
		h.name, _ = os.Hostname()
	}
	h.recallMemory()
	self, err := os.Executable()
	if err != nil {
		return 126, err
	}
	if h.tr, err = newTracer(h, h.wide); err != nil {
		return 126, err
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	// The terminal sends its signals to the command too; what is sent to
	// this process alone is passed on.
	sig := make(chan os.Signal, 4)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGHUP)
	go func() {
		for s := range sig {
			if s == syscall.SIGTERM || s == syscall.SIGHUP {
				_ = syscall.Kill(h.tr.root, s.(syscall.Signal))
			}
		}
	}()
	go h.seek(ctx, c, self)
	go h.tend()
	code, err := h.tr.run(path, args)
	h.saveMemory(code)
	return code, err
}

// wide is how many children whoever starts them should have under way at
// once: some always wait, so a computer that joins later finds work.
func (h *home) wide() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := h.places
	for w := range h.bodies {
		n += w.places
	}
	return max(n, 2*h.places)
}

func (h *home) memoryFile() string {
	d, err := os.UserCacheDir()
	if err != nil {
		return ""
	}
	return filepath.Join(d, "mycelium", "one", strings.ReplaceAll(strings.Trim(h.root, "/"), "/", "-")+".json")
}

func (h *home) recallMemory() {
	if b, err := os.ReadFile(h.memoryFile()); err == nil {
		_ = json.Unmarshal(b, &h.mem)
	}
	if h.mem.Kinds == nil {
		h.mem.Kinds = map[string]*kindStat{}
	}
	if h.mem.Hot == nil {
		h.mem.Hot = map[string]bool{}
	}
	if h.mem.Over <= 0 {
		h.mem.Over = 100 * time.Millisecond
	}
}

func (h *home) saveMemory(code int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for p := range h.mem.Hot {
		if !body.Under(p, h.root) && !body.Under(p, "/usr") && !body.Under(p, "/etc") && strings.Contains(p, "/tmp") || body.Lstat(filepath.Clean(p)) == nil {
			delete(h.mem.Hot, p)
		}
	}
	if at := h.memoryFile(); at != "" {
		_ = os.MkdirAll(filepath.Dir(at), 0o700)
		if b, err := json.Marshal(h.mem); err == nil {
			tmp := at + "." + strconv.Itoa(os.Getpid())
			if os.WriteFile(tmp, b, 0o600) == nil {
				_ = os.Rename(tmp, at)
			}
		}
	}
	at := os.Getenv("MYCE_ONE_LOG")
	if at == "" {
		return
	}
	b, _ := json.Marshal(map[string]any{"wall": h.since(time.Now()), "code": code, "overhead_ms": h.mem.Over.Milliseconds(), "places": h.places, "events": h.log})
	_ = os.WriteFile(at, b, 0o600)
}

// myCPUs are the processors this process may use.
func myCPUs() (cs []int) {
	var s unix.CPUSet
	if unix.SchedGetaffinity(0, &s) == nil {
		for i := range 1024 {
			if s.IsSet(i) {
				cs = append(cs, i)
			}
		}
	}
	if len(cs) == 0 {
		for i := range runtime.NumCPU() {
			cs = append(cs, i)
		}
	}
	return
}

// cpuTicks is the time those processors were busy and in all.
func cpuTicks(cpus []int) (busy, total int64) {
	b, _ := os.ReadFile("/proc/stat")
	for _, l := range strings.Split(string(b), "\n") {
		f := strings.Fields(l)
		if len(f) < 9 || !strings.HasPrefix(f[0], "cpu") {
			continue
		}
		n, err := strconv.Atoi(f[0][3:])
		if err != nil || !slices.Contains(cpus, n) {
			continue
		}
		for i, x := range f[1:9] {
			v, _ := strconv.ParseInt(x, 10, 64)
			total += v
			if i != 3 && i != 4 {
				busy += v
			}
		}
	}
	return
}
