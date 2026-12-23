//go:build !windows

package follow

import (
	"cmp"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"mycelium/v7/body"
)

// What a machine asks of a command that was typed somewhere and waits there.
const (
	routeWants  = "/typed/wants"
	routeBegin  = "/typed/begin"
	routeStays  = "/typed/stays"
	routeOutput = "/typed/output"
	routeEnd    = "/typed/end"
)

// Caller is a typed command, and the only one who knows its settings. Whoever
// got its job asks it to begin and reads its files from here. How it ended
// there counts only if it ended well and hold can still stop the command here
// as if it had never begun. Then what it changed is made here.
type Caller struct {
	child body.Child
	hold  func() (decide func(gone bool), ok bool)
	print func(body.Out) error // shows output here

	mu      sync.Mutex
	changed *sync.Cond
	spool   string
	turn    int
	over    bool
	outs    []body.Out
	size    int
	busy    sync.WaitGroup // output on its way
	results chan Ended
}

// Ended is how it ended.
type Ended struct {
	Machine string // where it ran
	Code    int
	Why     string // why that doesn't count
}

// order is what a guest is told while its job runs.
type order struct {
	N int // a signal, or below zero the time after a pause
}

type begun struct {
	No    string
	Turn  int
	Child body.Child
}

type turnOf struct{ Turn int }

// Part, exported for net/rpc, is a piece of what a command left behind: how it ended, a change, or
// more of the last change's contents. The last part says so.
type Part struct {
	End    *body.Ending
	Was    []body.Read // what the changed names were when it began
	Write  *body.Write
	Data   []byte
	Last   bool
	Opened []string // with the last
}

func NewCaller(child body.Child, hold func() (decide func(gone bool), ok bool), print func(body.Out) error) *Caller {
	c := &Caller{child: child, hold: hold, print: print, results: make(chan Ended, 1)}
	c.changed = sync.NewCond(&c.mu)
	return c
}

// Done gives its end once.
func (c *Caller) Done() <-chan Ended { return c.results }

// Over makes sure that no machine begins or ends it any more.
func (c *Caller) Over() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.over = true
	c.changed.Broadcast()
}

// end is called with c.mu held.
func (c *Caller) end(e Ended) {
	c.over = true
	c.changed.Broadcast()
	c.results <- e
}

func (c *Caller) routes(m *http.ServeMux) {
	m.HandleFunc(routeWants, func(w http.ResponseWriter, r *http.Request) {
		var q bool
		if ask(w, r, &q) {
			answer(w, c.child)
		}
	})
	m.HandleFunc(routeBegin, c.begin)
	m.HandleFunc(routeStays, c.stays)
	m.HandleFunc(routeOutput, c.output)
	m.HandleFunc(routeEnd, c.finish)
}

func (c *Caller) begin(w http.ResponseWriter, r *http.Request) {
	var q bool
	if !ask(w, r, &q) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.over {
		answer(w, begun{No: "it goes on only where it was typed"})
		return
	}
	c.turn++
	c.outs, c.size = nil, 0
	c.changed.Broadcast()
	answer(w, begun{Turn: c.turn, Child: c.child})
}

// stays is open for as long as that machine's result is wanted, so each side
// notices when the other is gone.
func (c *Caller) stays(w http.ResponseWriter, r *http.Request) {
	var q turnOf
	if !ask(w, r, &q) {
		return
	}
	stop := context.AfterFunc(r.Context(), func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.turn == q.Turn && !c.over {
			c.end(Ended{Why: "the machine it ran on is gone"})
		}
	})
	defer stop()
	w.WriteHeader(http.StatusOK)
	_ = http.NewResponseController(w).Flush()
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.turn == q.Turn && !c.over {
		c.changed.Wait()
	}
}

// mostKept is the most output that waits here for a run to end.
const mostKept = 64 << 20

// output keeps what it prints until it is known to count.
func (c *Caller) output(w http.ResponseWriter, r *http.Request) {
	in := gob.NewDecoder(r.Body)
	var q turnOf
	if in.Decode(&q) != nil {
		return
	}
	c.busy.Add(1)
	defer c.busy.Done()
	for {
		var o body.Out
		if in.Decode(&o) != nil {
			answer(w, true)
			return
		}
		c.mu.Lock()
		if c.turn != q.Turn || c.over {
			c.mu.Unlock()
			return
		}
		c.outs = append(c.outs, o)
		if c.size += len(o.Data); c.size > mostKept {
			c.end(Ended{Why: "it prints more than can wait for its end"})
		}
		c.mu.Unlock()
	}
}

// finish takes what a command left behind and makes its changes here.
func (c *Caller) finish(w http.ResponseWriter, r *http.Request) {
	in := gob.NewDecoder(r.Body)
	var q turnOf
	var first Part
	if in.Decode(&q) != nil || in.Decode(&first) != nil || first.End == nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	c.busy.Wait()
	dir, err := os.MkdirTemp(c.spool, "changes-")
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	defer os.RemoveAll(dir)
	ws, err := receive(in, dir)
	if err != nil { // it can send them again
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.turn != q.Turn || c.over {
		answer(w, "it is not wanted any more")
		return
	}
	e := Ended{Machine: r.Header.Get("X-Machine"), Code: first.End.Code, Why: first.End.Why}
	if e.Why == "" && e.Code != 0 {
		e.Why = "it failed there, which may be because of where it ran"
	}
	if e.Why == "" {
		e.Why = c.accept(first.Was, ws)
	}
	c.end(e)
	answer(w, e.Why)
}

// accept puts this end in the place of the command here, or says why it can't.
func (c *Caller) accept(was []body.Read, ws []body.Write) string {
	decide, ok := c.hold()
	if !ok {
		return "it has begun to do something where it was typed"
	}
	if err := settle(was, ws); err != nil {
		decide(false)
		return err.Error()
	}
	decide(true)
	for _, o := range c.outs {
		if c.print(o) != nil { // whoever read it has left, as it would have met here
			break
		}
	}
	return ""
}

func receive(in *gob.Decoder, dir string) (ws []body.Write, err error) {
	var f *os.File
	defer func() { f.Close() }()
	for {
		var p Part
		if err := in.Decode(&p); err != nil {
			return nil, err
		}
		if p.Write != nil {
			f.Close()
			f = nil
			if p.Write.Kind == 'f' {
				p.Write.Kept = filepath.Join(dir, fmt.Sprint(len(ws)))
				if f, err = os.OpenFile(p.Write.Kept, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err != nil {
					return nil, err
				}
			}
			ws = append(ws, *p.Write)
		}
		if len(p.Data) > 0 {
			if _, err := f.Write(p.Data); err != nil {
				return nil, err
			}
		}
		if p.Last {
			err := f.Close()
			if f == nil {
				err = nil
			}
			f = nil
			return ws, err
		}
	}
}

// settle makes the changes here if nobody else changed the same names since
// it saw them. Files a program only read may have changed: it might as well
// have read them before that had it run here.
func settle(was []body.Read, ws []body.Write) error {
	changed := map[string]bool{}
	kept := map[string]bool{} // what others made of a file stays, so a link to it would lead to other contents
	for _, r := range was {
		now := body.Lstat(r.Path).Sig()
		changed[r.Path] = now != r.Sig
		kept[r.Path] = body.Contents(now) != body.Contents(r.Sig)
	}
	for _, w := range ws { // but not to one that is replaced first
		if w.Kind == 'f' {
			kept[w.Path] = false
		}
	}
	ws = slices.DeleteFunc(ws, func(w body.Write) bool {
		if !changed[w.Path] {
			return false
		}
		if same(w) {
			return true
		}
		kept[w.Path] = cached(w.Path)
		return kept[w.Path]
	})
	ws = slices.DeleteFunc(ws, func(w body.Write) bool { return w.Kind == 'h' && kept[w.Link] && cached(w.Path) })
	for _, w := range ws {
		if w.Kind != 'd' && changed[w.Path] || w.Kind == 'h' && kept[w.Link] {
			return errors.New("something else changed " + w.Path + " meanwhile")
		}
	}
	_, err := body.Apply(ws)
	return err
}

// same says that what is here now is what it would become.
func same(w body.Write) bool {
	m := body.Lstat(w.Path)
	switch w.Kind {
	case 'x':
		return m == nil
	case 'l':
		return m != nil && m.Link == w.Link
	case 'f':
		if st, err := os.Stat(w.Kept); err != nil || !m.Regular() || m.Size != st.Size() {
			return false
		}
		a, err1 := os.Open(w.Kept)
		b, err2 := os.Open(w.Path)
		defer a.Close()
		defer b.Close()
		return errors.Join(err1, err2) == nil && equal(a, b)
	}
	return false
}

func equal(a, b io.Reader) bool {
	x, y := make([]byte, 64<<10), make([]byte, 64<<10)
	for {
		n, err := io.ReadFull(a, x)
		m, _ := io.ReadFull(b, y)
		if n != m || string(x[:n]) != string(y[:m]) {
			return false
		}
		if err != nil {
			return true
		}
	}
}

// caches are folders whose programs expect others to add to them at any time
// and can make again what they miss.
var caches = sync.OnceValue(func() (out []string) {
	home, _ := os.UserHomeDir()
	own, _ := os.UserCacheDir()
	config, _ := os.UserConfigDir()
	out = append(out, own, filepath.Join(home, ".cache"), filepath.Join(home, ".npm"), filepath.Join(config, "go", "telemetry"), os.Getenv("XDG_CACHE_HOME"), os.Getenv("GOCACHE"), os.Getenv("GOMODCACHE"),
		filepath.Join(cmp.Or(os.Getenv("GOPATH"), filepath.Join(home, "go")), "pkg"), filepath.Join(cmp.Or(os.Getenv("CARGO_HOME"), filepath.Join(home, ".cargo")), "registry"))
	return slices.DeleteFunc(out, func(s string) bool { return s == "" })
})

func cached(p string) bool {
	return slices.ContainsFunc(caches(), func(d string) bool { return body.Under(p, d) })
}

// sendBack gives the caller how it ended and what it changed. each calls its
// argument for every change, with where a file's contents are.
func sendBack(send func(Part) error, end body.Ending, opened []string, seen map[string]string, each func(func(body.Write, string) error) error) error {
	end.Out = nil
	first := Part{End: &end}
	if end.Why != "" {
		return errors.Join(send(first), send(Part{Last: true}))
	}
	var ws []body.Write
	var at []string
	if err := each(func(w body.Write, p string) error {
		ws, at = append(ws, w), append(at, p)
		return nil
	}); err != nil {
		return err
	}
	for i, w := range ws {
		if s, ok := seen[w.Path]; ok {
			if w.Kind == 'o' && s == (*body.Meta)(nil).Sig() { // new then, so there is nothing it replaces
				ws[i].Kind = 'd'
			}
			first.Was = append(first.Was, body.Read{Path: w.Path, Sig: s})
		}
		if s, ok := seen[w.Link]; ok && w.Kind == 'h' {
			first.Was = append(first.Was, body.Read{Path: w.Link, Sig: s})
		}
	}
	if err := send(first); err != nil {
		return err
	}
	b := make([]byte, 1<<20)
	for i, w := range ws {
		if err := send(Part{Write: &w}); err != nil {
			return err
		}
		if w.Kind != 'f' {
			continue
		}
		f, err := os.Open(at[i])
		if err != nil {
			return err
		}
		for {
			n, rerr := f.Read(b)
			if n > 0 {
				if err := send(Part{Data: b[:n]}); err != nil {
					f.Close()
					return err
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				f.Close()
				return rerr
			}
		}
		f.Close()
	}
	return send(Part{Last: true, Opened: opened})
}

// Kind names what uses the same things: the command in its folder.
func Kind(c body.Child) string { return kindOf(c) }

// kindOf names what opens the same files: the command in its folder.
func kindOf(c body.Child) string {
	return strings.Join(append([]string{c.Cwd}, names(append([]string{c.Path}, c.Argv[1:]...))...), " ")
}

func sigsOf(reads []body.Read) map[string]string {
	return maps.Collect(func(yield func(string, string) bool) {
		for _, r := range reads {
			if !strings.HasPrefix(r.Sig, "n") && !yield(r.Path, r.Sig) {
				return
			}
		}
	})
}
