//go:build !windows

package follow

import (
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/rpc"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/probe"
)

// Command is the hidden command of the process that keeps one job's guest.
const Command = "follow-run"

// hello opens each of the two connections to a guest that runs one job.
type hello struct {
	Run   string
	Job   bool
	Files bool
}

type begin struct {
	Typed  bool // a typed command: all it changed goes back
	Child  body.Child
	Binds  [][2]string // share number, path
	Own    []string    // the folders it writes in: shown through the view, written on the disk
	Bring  []string    // what to put back in its work folder
	Notes  string
	Now    int64
	Bare   bool // no folder is shared: everything goes over this connection
	Freeze bool // it may be put away
	Thaw   bool // it is on the disk, and goes on from there
	Intel  bool
}

// said is one thing a guest reports.
type said struct {
	Out    *body.Out
	Use    *use
	Up     bool
	Stays  string
	End    *body.Ending
	Notes  []byte // the progress file
	Opened []string
	OOM    bool
	Free   []span // of the disk of a job that was put away
}

// files answers a guest from the shelf.
type files struct {
	s    *shelf
	back *back
	left func(Part) error
}

func (f *files) List(p string, l *body.Listing) error {
	got, err := f.s.list(p)
	if err == nil {
		*l = *got
	}
	return err
}

func (f *files) Place(q [2]string, name *string) (err error) {
	if i := f.s.own(q[0]); i >= 0 {
		*name = strconv.Itoa(i) + strings.TrimPrefix(q[0], f.s.job.Folders[i].Seen)
		return nil
	}
	n, err := f.s.place(q[0], q[1])
	*name = filepath.Join(strconv.Itoa(len(f.s.job.Folders)+len(f.s.job.Shares)), n)
	return err
}

func (f *files) Fetch(q FetchAsk, b *body.Blob) error {
	i := f.s.own(q.Path)
	if i < 0 {
		return f.s.ask(routeFetch, q, b)
	}
	r, err := os.Open(f.s.job.here(i, q.Path))
	if err != nil {
		return err
	}
	defer r.Close()
	b.Sig, b.Data = body.Fixed, make([]byte, body.Chunk)
	n, err := r.ReadAt(b.Data, q.Off)
	b.Data = b.Data[:n]
	if err == io.EOF {
		err = nil
	}
	return err
}

// Put takes what the job made, a piece at a time; the empty piece is the last.
func (f *files) Put(b []byte, ok *bool) error { *ok = true; return f.back.put(b) }

// Left takes what a typed command changed, a part at a time.
func (f *files) Left(p Part, ok *bool) error { *ok = true; return f.left(p) }

// back receives a job's results from a guest that shares no folder.
type back struct {
	p    Plan
	w    *io.PipeWriter
	done chan error
}

func (b *back) put(d []byte) error {
	if b.w == nil {
		var r *io.PipeReader
		r, b.w = io.Pipe()
		b.done = make(chan error, 1)
		go func() {
			at := b.p.Disk + ".back"
			defer os.RemoveAll(at)
			err := os.Mkdir(at, 0o700)
			if err == nil {
				err = unship(r, at)
			}
			if err == nil {
				_, _ = io.Copy(io.Discard, r)
				err = bring(at, at, b.p.Folders[0].Path, b.p.Collect)
			}
			r.CloseWithError(err)
			b.done <- err
		}()
	}
	if len(d) != 0 {
		_, err := b.w.Write(d)
		return err
	}
	b.w.Close()
	return <-b.done
}

// Moved is how the process around a guest ends when its job was put away.
const Moved = 75

// keeper is the process around one job's guest.
type keeper struct {
	p     Plan
	use   string
	mu    sync.Mutex
	last  use
	send  func(order) // to the job, nil until it runs
	call  *call       // a typed command's side of it
	early []order
	pause func(bool) error // holds the job still
	said  string           // why the waiting command did not take the result
	yield func(bool) error // lets the owner's programs go first
}

func (k *keeper) tell(change func(*use)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	change(&k.last)
	b, _ := json.Marshal(k.last)
	if os.WriteFile(k.use+".new", b, 0o600) == nil {
		_ = os.Rename(k.use+".new", k.use)
	}
}

func (k *keeper) order(n int) {
	o := order{N: n}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.send != nil {
		k.send(o)
	} else {
		k.early = append(k.early, o)
	}
}

// Main runs one job in a guest of its own and ends as the job ended.
func Main(args []string) int {
	if len(args) != 2 {
		return 2
	}
	k := &keeper{use: args[1]}
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	b, err := os.ReadFile(args[0])
	if err == nil {
		err = json.Unmarshal(b, &k.p)
	}
	if err != nil {
		return k.fail(err)
	}
	_ = os.Remove(args[0])
	k.tell(func(u *use) { u.Moves = k.p.Save != "" })
	go k.hear(sig)
	go k.pauses()
	thaw := ""
	if k.p.Save != "" {
		if thaw, _, err = savedProgram(k.p.Save); err != nil {
			return k.fail(err)
		}
	}
	code, up, err := k.run(thaw)
	if err != nil && thaw != "" && !up {
		fmt.Fprintf(os.Stderr, "myce: its save can't be used (%v), so it starts again\n", err)
		code, _, err = k.run("")
	}
	if err != nil {
		return k.fail(err)
	}
	return code
}

func (k *keeper) fail(err error) int {
	c := &contract.Cause{Operation: "follow", Class: "host", Code: "guest_failed", Reason: err.Error()}
	var known *contract.CauseError
	if errors.As(err, &known) {
		c = &known.Cause
	}
	k.tell(func(u *use) { u.Cause = c })
	fmt.Fprintln(os.Stderr, "myce:", err)
	return 125
}

// hear passes signals on. One that comes with a request to save puts the job
// away instead.
func (k *keeper) hear(sig chan os.Signal) {
	for s := range sig {
		n := int(s.(syscall.Signal))
		if k.p.Save != "" && s == syscall.SIGTERM {
			if err := os.Remove(filepath.Join(k.p.Save, contract.CheckpointWanted)); err == nil {
				n = int(freeze)
			}
		}
		k.mu.Lock()
		running := k.send != nil
		k.mu.Unlock()
		if running {
			k.order(n)
			continue
		}
		// Nothing has run yet, so there is nothing to lose: an earlier save stands.
		_ = os.Remove(k.p.Disk)
		if n == int(freeze) {
			os.Exit(Moved)
		}
		os.Exit(128 + n)
	}
}

// pauses holds the guest and lets others go first, while the worker asks
// for that. Its processors are not this process's, so doing it to this one
// isn't enough.
func (k *keeper) pauses() {
	for on, low := false, false; ; time.Sleep(100 * time.Millisecond) { // a person's machine should feel free at once
		_, err := os.Stat(k.use + pauseWanted)
		k.mu.Lock()
		pause, yield := k.pause, k.yield
		k.mu.Unlock()
		if _, err := os.Stat(k.use + yieldWanted); yield != nil && (err == nil) != low {
			low = !low
			if err := yield(low); err != nil {
				fmt.Fprintln(os.Stderr, "myce: priority:", err)
			}
		}
		if want := err == nil; pause != nil && want != on {
			if err := pause(want); err != nil {
				fmt.Fprintln(os.Stderr, "myce: pause:", err)
				continue
			}
			if on = want; on {
				_ = os.WriteFile(k.use+pausedNow, nil, 0o600)
			} else {
				k.order(-int(time.Now().UnixNano())) // its clock stood still
				_ = os.Remove(k.use + pausedNow)
			}
		}
	}
}

// run is one life of the guest. up says whether the job got to run in it.
func (k *keeper) run(thaw string) (code int, up bool, err error) {
	p := k.p
	var child *body.Child
	if p.Typed != "" {
		c, b, err := answerTo(context.Background(), p)
		if err != nil {
			return 0, false, err
		}
		k.call, child = c, &b.Child
	}
	for i := range p.Folders {
		p.Folders[i].Seen = p.Folders[i].Path
	}
	_ = os.Remove(p.Disk)
	if thaw == "" {
		err = clone(filepath.Join(p.Dir, blank), p.Disk)
	} else {
		var f *os.File
		if f, err = os.Open(thaw); err == nil {
			var was saved
			was, err = unpack(f, p.Disk)
			f.Close()
			switch {
			case err != nil:
			case was.Donor != p.Donor.Machine:
				err = errors.New("the machine its files come from is not here")
			case len(was.Seen) != len(p.Folders):
				err = errors.New("its folders are not the same")
			default:
				for i := range p.Folders {
					p.Folders[i].Seen = was.Seen[i]
				}
				p.Notes = was.Notes
				p.About.UID, p.About.GID, p.About.Groups, p.About.Uname = was.UID, was.GID, was.Groups, was.Uname
			}
		}
	}
	defer os.Remove(p.Disk)
	if err != nil {
		return 0, false, err
	}
	program, err := os.ReadFile(programPath(p.Dir, p.About.Program))
	if err != nil {
		return 0, false, err
	}
	free, total, err := probe.FreeRAM()
	if err != nil {
		return 0, false, err
	}
	// What is free now is the most it may take: only pages it touches are
	// really taken.
	memory := max(min(free, total*3/4), 1<<30)
	if p.Limit != 0 {
		memory = min(max(p.Limit, 512<<20), total*3/4)
	}
	q := begin{Now: time.Now().UnixNano(), Bring: p.Collect, Notes: p.Notes, Bare: runtime.GOOS == "linux", Freeze: p.Save != "", Thaw: thaw != "", Intel: p.Intel}
	if child != nil {
		child.Whole, child.Net = true, true
		q.Typed, q.Child = true, *child
	} else {
		q.Child = body.Child{Whole: true, Net: p.Network, Path: p.Command[0], Argv: p.Command, Cwd: p.Workdir, Umask: 0o022,
			UID: p.About.UID, GID: p.About.GID, Groups: p.About.Groups, Uname: p.About.Uname}
	}
	var shares []body.Share
	for i, f := range p.Folders {
		if shares = append(shares, body.Share{Path: f.Path, ReadOnly: i > 0}); f.Own {
			q.Own = append(q.Own, f.Seen)
		}
	}
	for _, s := range p.Shares {
		q.Binds = append(q.Binds, [2]string{strconv.Itoa(len(shares)), s.Path})
		shares = append(shares, s)
	}
	shares = append(shares, body.Share{Path: p.Cache, ReadOnly: true})
	if q.Bare {
		shares = nil
	}
	g, err := body.Boot(p.Dir, program, body.Machine{CPUs: p.CPUs, Memory: memory &^ (1<<21 - 1), Shares: shares, Disk: p.Disk, Network: p.Network, Intel: p.Intel})
	if err != nil {
		return 0, false, err
	}
	defer g.Close()
	disk, err := os.Open(p.Disk)
	if err != nil {
		return 0, false, err
	}
	defer disk.Close()
	_ = os.Remove(p.Disk) // it is open where it is needed; its room is free again when that ends
	k.mu.Lock()
	k.pause, k.yield = g.Pause, g.Yield
	k.mu.Unlock()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	go func() { g.Wait(); cancel(errors.New("the guest stopped")) }()
	d := Open(p.Donor)
	fc, err := dial(g, hello{Run: "job", Job: true, Files: true})
	if err != nil {
		return 0, false, err
	}
	srv := rpc.NewServer()
	shelf := newShelf(ctx, d, p)
	if p.Known != "" {
		if err := shelf.remember(p.Known); err != nil {
			return 0, false, err
		}
	}
	shelf.lost = func(err error) { cancel(err); g.Close() }
	if err := srv.RegisterName("Files", &files{shelf, &back{p: p}, k.left(func(opened []string) { k.ended(shelf, d, said{End: &body.Ending{}, Opened: opened}) })}); err != nil {
		return 0, false, err
	}
	go srv.ServeConn(fc)
	c, err := dial(g, hello{Run: "job", Job: true})
	if err != nil {
		return 0, false, err
	}
	if !q.Typed {
		for name, v := range p.Env {
			q.Child.Env = append(q.Child.Env, name+"="+v)
		}
		slices.Sort(q.Child.Env)
	}
	if k.call != nil {
		k.call.open(ctx, func(err error) { cancel(err); g.Close() })
	}
	out := gob.NewEncoder(c)
	if err := out.Encode(q); err != nil {
		return 0, false, err
	}
	k.mu.Lock()
	k.send = func(o order) { _ = out.Encode(o) }
	for _, o := range k.early {
		k.send(o)
	}
	k.early = nil
	k.mu.Unlock()
	defer func() { k.mu.Lock(); k.send, k.pause = nil, nil; k.mu.Unlock() }()
	in := gob.NewDecoder(c)
	for {
		var m said
		if err := in.Decode(&m); err != nil {
			if cerr := context.Cause(ctx); cerr != nil {
				err = cerr
			}
			return 0, up, err
		}
		switch {
		case m.Up:
			up = true
		case m.Out != nil && k.call != nil:
			if err := k.call.print(*m.Out); err != nil {
				return 0, up, fmt.Errorf("the waiting command no longer takes its output: %w", err)
			}
		case m.Out != nil:
			w := os.Stdout
			if m.Out.FD == 2 {
				w = os.Stderr
			}
			_, _ = w.Write(m.Out.Data)
		case m.End != nil && k.call != nil:
			if k.said != "" {
				return 0, up, gone("its result was not used: " + k.said)
			}
			if m.End.Why != "" {
				return 0, up, errors.New(m.End.Why)
			}
			return m.End.Code, up, nil
		case m.Use != nil:
			k.tell(func(u *use) { u.RAM, u.CPU = max(u.RAM, m.Use.RAM), m.Use.CPU })
		case m.Notes != nil:
			if os.WriteFile(k.p.Notes+".new", m.Notes, 0o600) == nil {
				_ = os.Rename(k.p.Notes+".new", k.p.Notes)
			}
		case m.Stays != "":
			if err := os.WriteFile(filepath.Join(p.Save, contract.CheckpointRefused), []byte(m.Stays), 0o600); err != nil {
				return 0, up, err
			}
		case m.End != nil && m.End.Why != "":
			return 0, up, errors.New(m.End.Why)
		case m.End != nil && m.End.Frozen != nil:
			asked := time.Now()
			g.Close()
			g.Wait()
			about := saved{Donor: p.Donor.Machine, UID: p.About.UID, GID: p.About.GID, Groups: p.About.Groups, Uname: p.About.Uname, Notes: p.Notes}
			for _, f := range p.Folders {
				about.Seen = append(about.Seen, f.Seen)
			}
			return Moved, up, keep(p.Save, disk, about, m.Free, asked)
		case m.End != nil:
			k.ended(shelf, d, m)
			return m.End.Code, up, nil
		}
	}
}

// ended keeps what this run teaches the next of its kind.
func (k *keeper) ended(s *shelf, d *Donor, m said) {
	s.mu.Lock()
	late := s.late
	s.mu.Unlock()
	k.tell(func(u *use) { u.OOM, u.Late = m.OOM && m.End.Signal == int(syscall.SIGKILL), late })
	if m.End.Code == 0 {
		short, stop := context.WithTimeout(context.Background(), 5*time.Second)
		_ = d.call(short, routeUsed, s.missed(m.Opened), nil)
		stop()
	}
}

// left hands what a typed command leaves behind to where it was typed.
func (k *keeper) left(ended func(opened []string)) func(Part) error {
	var w *io.PipeWriter
	var enc *gob.Encoder
	var done chan error
	var said *string
	code := 0
	return func(p Part) error {
		if p.End != nil {
			code = p.End.Code
			k.call.done.Store(true)
			if err := k.call.flush(); err != nil {
				return err
			}
			w, enc, done, said = k.call.stream(routeEnd)
		}
		if p.Last && code == 0 && ended != nil {
			ended(p.Opened) // while there is still someone to tell
		}
		if err := enc.Encode(p); err != nil || !p.Last {
			return err
		}
		w.Close()
		err := <-done
		k.said = *said
		return err
	}
}

func dial(g *body.Own, h hello) (io.ReadWriteCloser, error) {
	c, err := g.Dial()
	if err != nil {
		return nil, err
	}
	return c, gob.NewEncoder(c).Encode(h)
}
