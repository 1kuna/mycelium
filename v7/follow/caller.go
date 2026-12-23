//go:build !windows

package follow

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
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
// there counts only if it ended well, hold can still stop the command here, and
// nothing it saw has changed since the command here began: then neither that
// one nor anyone else had a part in what it saw, and stopping the one here is
// as if it had never begun. Then what it changed is made here, all or nothing.
type Caller struct {
	Began int64 // when the command here did, by the clock that dates files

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
	Saw    []body.Read // all it knew of the files here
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
		e.Why = c.accept(first.Saw, ws)
	}
	c.end(e)
	answer(w, e.Why)
}

// accept puts this end in the place of the command here, or says why it can't.
func (c *Caller) accept(saw []body.Read, ws []body.Write) string {
	decide, ok := c.hold()
	if !ok {
		return "it has begun to do something where it was typed"
	}
	if err := settle(c.Began, saw, ws); err != nil {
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

// settle makes the changes here if all the command saw is as it was at began.
func settle(began int64, saw []body.Read, ws []body.Write) error {
	changed := func(p string) error { return errors.New(p + " has changed since it began") }
	same := func(p string, m *body.Meta) bool { return m.Ctime < began && body.DatedHere(p) }
	for _, r := range saw {
		if body.Under(r.Path, "/proc") || body.Under(r.Path, "/sys") || body.Under(r.Path, "/dev") && !body.Under(r.Path, "/dev/shm") {
			continue // not files, and not what is here
		}
		m := body.Lstat(r.Path)
		listed := strings.HasPrefix(r.Sig, "n")
		switch {
		case !listed && m.Sig() != r.Sig || listed && m == nil:
			return changed(r.Path)
		case m == nil: // it may have been there: its folder can tell
			d := filepath.Dir(r.Path)
			for ; m == nil && d != "/"; d = filepath.Dir(d) {
				if m = body.Lstat(d); m != nil {
					break
				}
			}
			if m == nil {
				m = body.Lstat(d)
			}
			if !same(d, m) {
				return changed(d)
			}
		case m.Dir() && !listed: // only passed through, and others may add to it. That dates both alike.
			if born := body.Born(r.Path); !same(r.Path, m) && (m.Ctime != m.Mtime || born == 0 || born >= began) {
				return changed(r.Path)
			}
		case !same(r.Path, m):
			return changed(r.Path)
		}
	}
	for _, w := range ws {
		if m := body.Lstat(w.Path); m != nil && !same(w.Path, m) {
			return changed(w.Path)
		}
	}
	_, err := body.Apply(ws, saw)
	return err
}

// sendBack gives the caller how it ended and what it changed. each calls its
// argument for every change, with where a file's contents are. Then seen gives
// all it knew of the files here.
func sendBack(send func(Part) error, end body.Ending, opened []string, seen func() []body.Read, each func(func(body.Write, string) error) error) error {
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
	first.Saw = seen() // with what looking for its changes showed: what is in a folder it moved whole
	was := sigsOf(first.Saw)
	for i, w := range ws {
		if w.Kind == 'o' && was[w.Path] == (*body.Meta)(nil).Sig() { // new then, so there is nothing it replaces
			ws[i].Kind = 'd'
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
