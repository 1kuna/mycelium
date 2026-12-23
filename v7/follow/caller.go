//go:build !windows

package follow

import (
	"cmp"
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
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/body"
)

// What a machine asks of a command that was typed somewhere and waits there.
const (
	routeWants  = "/typed/wants"
	routeBegin  = "/typed/begin"
	routeInput  = "/typed/input"
	routeOutput = "/typed/output"
	routeWatch  = "/typed/watch"
	routeSignal = "/typed/signal"
	routeEnd    = "/typed/end"
)

// Caller is a typed command that waits for its result, and the only one who
// knows its settings and what is typed. Whoever got its job asks it to begin.
// On its own machine it then simply runs here; anywhere else its files are
// read from here, and what it changed there is made here when it has ended.
type Caller struct {
	Child  body.Child
	Input  bool             // Feed gets what is typed
	Print  func(body.Out)   // shows output here
	Say    func(why string) // tells the person something
	Before *Caller          // the same command, whose result could not be used
	Away   func()           // it begins on another machine for the first time
	// Run starts it here and tells use and end.
	Run func(at func(ram uint64, cpu float64, card uint64)) (signal func(syscall.Signal), done <-chan Ended, err error)

	mu      sync.Mutex
	changed *sync.Cond
	spool   string
	turn    int
	begun   bool
	here    bool
	over    bool
	last    use
	end     *Ended
	signal  func(syscall.Signal)
	typed   []order // from the start, so another try gets the same
	printed map[uint32][]byte
	at      map[uint32]int
	once    sync.Once
	busy    sync.WaitGroup // output on its way
	results chan Ended
	told    chan bool // closed when the machine's worker knows how it ended here
}

// Ended is how it ended.
type Ended struct {
	Machine      string // where it ran, "" for here
	Code, Signal int
	Again        string // why its changes can't be used, and it has to run here
}

type order struct {
	N    int // a signal, or below zero the time after a pause
	Data []byte
	EOF  bool
	Size *unix.Winsize
}

type beginAsk struct {
	Machine string
	Native  bool // it is the caller's own
}

type begun struct {
	No    string
	Turn  int
	Child body.Child
}

type turnOf struct{ Turn, Signal int }

type watched struct {
	Use use
	End *Ended
}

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

func (c *Caller) init(spool string) {
	c.changed, c.spool = sync.NewCond(&c.mu), spool
	c.printed, c.at, c.results = map[uint32][]byte{}, map[uint32]int{}, make(chan Ended, 1)
	c.told = make(chan bool)
	if c.Before != nil {
		c.Before.mu.Lock()
		c.printed = c.Before.printed
		c.Before.mu.Unlock()
	}
}

// Done gives its end once.
func (c *Caller) Done() <-chan Ended { return c.results }

// Begun says whether some machine has taken it, and not given it back.
func (c *Caller) Begun() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.begun }

// Told waits a moment until this machine's worker knows how it ended here.
func (c *Caller) Told() {
	if c.Here() {
		select {
		case <-c.told:
		case <-time.After(time.Second):
		}
	}
}

// Here says whether it runs on this machine.
func (c *Caller) Here() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.here }

// Typed is all that was typed for it, and whether that was the end.
func (c *Caller) Typed() (all []byte, eof bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.typed {
		all, eof = append(all, o.Data...), eof || o.EOF
	}
	return
}

// Over makes sure that no machine begins it any more. It is false when one
// that runs here can't be taken back.
func (c *Caller) Over() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.here {
		c.over = true
		c.changed.Broadcast()
	}
	return !c.here
}

func (c *Caller) Type(b []byte)          { c.order(order{Data: slices.Clone(b)}) }
func (c *Caller) NoMore()                { c.order(order{EOF: true}) }
func (c *Caller) Resize(w *unix.Winsize) { c.order(order{Size: w}) }
func (c *Caller) Signal(s syscall.Signal) {
	c.mu.Lock()
	send := c.signal
	c.mu.Unlock()
	if send != nil {
		send(s)
		return
	}
	c.order(order{N: int(s)})
}

func (c *Caller) order(o order) {
	c.mu.Lock()
	c.typed = append(c.typed, o)
	c.mu.Unlock()
	c.changed.Broadcast()
}

func (c *Caller) routes(m *http.ServeMux) {
	m.HandleFunc(routeBegin, c.begin)
	m.HandleFunc(routeWants, func(w http.ResponseWriter, r *http.Request) { answer(w, c.Child) })
	m.HandleFunc(routeInput, c.input)
	m.HandleFunc(routeOutput, c.output)
	m.HandleFunc(routeWatch, c.watch)
	m.HandleFunc(routeSignal, func(w http.ResponseWriter, r *http.Request) {
		var q turnOf
		if ask(w, r, &q) {
			c.Signal(syscall.Signal(q.Signal))
			answer(w, true)
		}
	})
	m.HandleFunc(routeEnd, c.finish)
}

func (c *Caller) begin(w http.ResponseWriter, r *http.Request) {
	var q beginAsk
	if !ask(w, r, &q) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.over || c.end != nil:
		answer(w, begun{No: "the command it was typed as is over"})
		return
	case c.here && !q.Native:
		answer(w, begun{No: "it already runs where it was typed"})
		return
	case c.here:
		answer(w, begun{Turn: c.turn})
		return
	}
	if c.begun {
		c.Say("starting again on " + q.Machine)
	}
	if !q.Native && c.turn == 0 {
		c.Away()
	}
	c.turn++
	c.begun = true
	c.last = use{}
	clear(c.at)
	c.changed.Broadcast()
	b := begun{Turn: c.turn, Child: c.Child}
	b.Child.Fed = c.Input
	if q.Native {
		c.here = true
		signal, done, err := c.Run(func(ram uint64, cpu float64, card uint64) {
			c.mu.Lock()
			c.last = use{RAM: max(c.last.RAM, ram), CPU: cpu, Card: max(c.last.Card, card)}
			c.mu.Unlock()
			c.changed.Broadcast()
		})
		if err != nil {
			c.Say(err.Error())
			c.end = &Ended{Code: 126}
			c.results <- *c.end
		} else {
			c.signal = signal
			go func() {
				e := <-done
				c.mu.Lock()
				c.end = &e
				c.mu.Unlock()
				c.changed.Broadcast()
				c.results <- e
			}()
		}
	}
	answer(w, b)
}

// watch tells the machine what the command uses while it runs here.
func (c *Caller) watch(w http.ResponseWriter, r *http.Request) {
	out := gob.NewEncoder(w)
	c.stream(w, r, func() (func() error, bool) {
		x := watched{c.last, c.end}
		return func() error { return out.Encode(x) }, x.End != nil
	}, func() any { return [2]any{c.last, c.end != nil} })
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.end != nil && r.Context().Err() == nil {
		c.once.Do(func() { close(c.told) })
	}
}

// input passes on what is typed here, from the start.
func (c *Caller) input(w http.ResponseWriter, r *http.Request) {
	var q turnOf
	if !ask(w, r, &q) {
		return
	}
	out := gob.NewEncoder(w)
	n := 0
	c.stream(w, r, func() (func() error, bool) {
		if c.turn != q.Turn || c.over || c.end != nil {
			return func() error { return nil }, true
		}
		more := c.typed[n:]
		n = len(c.typed)
		return func() error {
			for _, o := range more {
				if err := out.Encode(o); err != nil {
					return err
				}
			}
			return nil
		}, false
	}, func() any { return [4]any{len(c.typed), c.turn, c.over, c.end != nil} })
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.turn == q.Turn && !c.over && c.end == nil && r.Context().Err() != nil {
		c.end = &Ended{Again: "the machine it ran on is gone"}
		c.changed.Broadcast()
		c.results <- *c.end
	}
}

// stream sends what next has each time state changes.
func (c *Caller) stream(w http.ResponseWriter, r *http.Request, next func() (send func() error, last bool), state func() any) {
	gone := false
	stop := make(chan bool)
	defer close(stop)
	go func() {
		select {
		case <-r.Context().Done():
			c.mu.Lock()
			gone = true
			c.mu.Unlock()
			c.changed.Broadcast()
		case <-stop:
		}
	}()
	w.WriteHeader(http.StatusOK)
	for {
		c.mu.Lock()
		was := state()
		send, last := next()
		c.mu.Unlock()
		if send() != nil || http.NewResponseController(w).Flush() != nil || last {
			return
		}
		c.mu.Lock()
		for !gone && state() == was {
			c.changed.Wait()
		}
		over := gone
		c.mu.Unlock()
		if over {
			return
		}
	}
}

// most of the output that is kept to tell whether another try repeats it.
const mostKept = 8 << 20

// output shows what it prints. What an earlier try printed isn't shown again.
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
		c.show(o)
		c.mu.Unlock()
	}
}

// Show prints what a run here says when an earlier try has printed already.
func (c *Caller) Show(o body.Out) { c.mu.Lock(); defer c.mu.Unlock(); c.show(o) }

// Printed says whether an earlier try has printed anything.
func (c *Caller) Printed() bool { return len(c.printed) > 0 }

// show prints o but for what an earlier try has printed already. c.mu is held.
func (c *Caller) show(o body.Out) {
	p, at := c.printed[o.FD], c.at[o.FD]
	n := min(len(p)-at, len(o.Data))
	if n > 0 && string(p[at:at+n]) != string(o.Data[:n]) {
		c.Say("this try prints something else than the last one did")
		p, n = p[:at], 0
	}
	c.at[o.FD] += len(o.Data)
	o.Data = o.Data[n:]
	if len(p) < mostKept {
		p = append(p, o.Data...)
	}
	c.printed[o.FD] = p
	if len(o.Data) > 0 {
		c.Print(o)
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
	if c.turn != q.Turn || c.over || c.end != nil {
		answer(w, "it is not this machine's any more")
		return
	}
	e := Ended{Machine: r.Header.Get("X-Machine"), Code: first.End.Code, Signal: first.End.Signal}
	if first.End.Why != "" {
		e.Again = first.End.Why
	} else if err := settle(first.Was, ws); err != nil {
		e.Again = err.Error()
	}
	c.end = &e
	c.changed.Broadcast()
	c.results <- e
	answer(w, e.Again)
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

// Card is the most GPU memory it used here.
func (c *Caller) Card() uint64 { c.mu.Lock(); defer c.mu.Unlock(); return c.last.Card }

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
