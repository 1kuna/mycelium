//go:build !windows

package follow

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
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
	"sync/atomic"
	"syscall"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/probe"
)

// Command is the hidden command of the process that keeps one job's guest.
const Command = "follow-run"

// hello opens each of the two connections to a guest: one on which the guest
// asks for files, and one for the job itself.
type hello struct {
	Files bool
	Look  bool // it asks only what programs find the processor can do
}

type begin struct {
	Child  body.Child
	Saves  string // where it saves, if anywhere, and which share that is here
	Theirs string
	Own    []string // the folders it writes in: shown through the view, written on the disk
	Bring  []string // what to put back in its work folder
	Notes  string
	Now    int64
	Limit  uint64 // the job's own, 0 for none
	Bare   bool   // no folder is shared: everything goes over this connection
	Save   bool   // it may be put away
	Thaw   bool   // it is on the disk, and goes on from there
}

// order is what the job's guest is told while it runs.
type order struct {
	Signal int
	Freeze bool
	Copy   bool // stand still with what you are on the disk
	Go     bool // and run on
}

// said is one thing a guest reports.
type said struct {
	Out    *body.Out
	Use    *use
	Up     bool   // the job runs, or runs again
	Stays  string // why it could not be put away
	Held   bool   // it stands still, and its disk has a copy of it
	NoCopy string // why there is none
	End    *body.Ending
	Notes  []byte // the progress file
	Opened []string
	OOM    bool
	Free   []span   // of the disk of a job that was put away or copied
	Limit  bool     // it was the job's own that it ran into
	Can    []string // features, before the job runs
}

// files answers a guest from the shelf.
type files struct {
	s     *shelf
	back  *back
	shelf int // which of the guest's shares the shelf is
}

func (f *files) List(p string, l *body.Listing) error {
	got, err := f.s.list(p)
	if err == nil {
		*l = *got
	}
	return err
}

// Again is List as it is now.
func (f *files) Again(p string, l *body.Listing) error {
	got, err := f.s.again(p)
	if err == nil {
		*l = *got
	}
	return err
}

// InUse is body.InUse on the donor.
func (f *files) InUse(what string, there *bool) error {
	ctx, cancel := context.WithTimeout(f.s.ctx, 5*time.Second)
	defer cancel()
	return f.s.d.call(ctx, routeInUse, what, there)
}

func (f *files) Place(q [2]string, name *string) (err error) {
	if i := f.s.own(q[0]); i >= 0 {
		*name = strconv.Itoa(i) + strings.TrimPrefix(q[0], f.s.job.Folders[i].Seen)
		return nil
	}
	n, err := f.s.place(q[0], q[1])
	*name = filepath.Join(strconv.Itoa(f.shelf), n)
	return err
}

// Fetch is a part of a file, for a guest without shared folders.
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

// back receives a job's results from a guest that shares no folder.
type back struct {
	mu   sync.Mutex
	p    Plan
	w    *io.PipeWriter
	done chan error
}

func (b *back) serve(srv *rpc.Server, conn io.ReadWriteCloser) {
	srv.ServeConn(conn)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done != nil {
		_ = b.finish(errors.New("guest result connection closed"))
	}
}

func (b *back) put(d []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.w != nil && b.done == nil {
		return io.ErrClosedPipe
	}
	if b.w == nil {
		var r *io.PipeReader
		r, b.w = io.Pipe()
		b.done = make(chan error, 1)
		go func() {
			err := b.receive(r)
			r.CloseWithError(err)
			b.done <- err
		}()
	}
	if len(d) != 0 {
		_, err := b.w.Write(d)
		return err
	}
	return b.finish(nil)
}

func (b *back) finish(err error) error {
	_ = b.w.CloseWithError(err)
	result := <-b.done
	b.done = nil
	return result
}

func (b *back) receive(r io.Reader) (err error) {
	at, err := os.MkdirTemp(filepath.Dir(b.p.Disk), filepath.Base(b.p.Disk)+".back-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(at)) }()
	if err := unship(r, at); err != nil {
		return err
	}
	// The empty RPC piece commits the transfer. A disconnected guest may
	// have sent the whole tar without sending that final piece.
	if _, err := io.Copy(io.Discard, r); err != nil {
		return err
	}
	return bring(at, at, b.p.Folders[0].Path, b.p.Collect, os.Getuid())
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
	early []order
	asked *order // the last stop passed on
	// leaving is set once it is asked to end or to be put away.
	leaving bool
	yield   func(bool) error // lets the owner's programs go first
	out     outputs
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

func (k *keeper) order(o order) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.send != nil {
		k.send(o)
		k.asked = &o
	} else {
		k.early = append(k.early, o)
	}
}

// note says something of its own among what the job prints.
func (k *keeper) note(what ...any) {
	_ = k.out.write(noted, []byte("myce: "+fmt.Sprintln(what...)))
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
	if k.out.sent = k.p.LogAt; k.p.Save != "" {
		beside := filepath.Dir(k.p.Save)
		k.out.log, k.out.own, k.out.tail = filepath.Join(beside, contract.LogSentFile), filepath.Join(beside, contract.LogApartFile), filepath.Join(beside, contract.LogTailFile)
	}
	go k.hear(sig)
	go k.yields()
	var thaw []string
	if k.p.Save != "" {
		if thaw, _, err = savedProgram(k.p.Save); err != nil {
			return k.fail(err)
		}
	}
	code, up, err := k.run(thaw)
	// Anything else that kept it from waking may be over the next time.
	if bad := new(badSave); thaw != nil && !up && errors.As(err, bad) {
		k.mu.Lock()
		asked := k.asked
		k.mu.Unlock()
		if asked != nil { // the guest that got it is gone
			k.leave(*asked)
		}
		k.note("its save can't be used, so it starts again:", err)
		if err := k.out.anew(); err != nil {
			return k.fail(err)
		}
		code, _, err = k.run(nil)
	}
	if err != nil {
		return k.fail(err)
	}
	return code
}

func (k *keeper) fail(err error) int {
	var known *contract.CauseError
	var pathErr *os.PathError
	c := &contract.Cause{Operation: "follow", Class: "host", Code: "guest_failed"}
	switch {
	case errors.As(err, &known):
		c = &known.Cause
	case errors.As(err, &pathErr):
		c.Reason = fmt.Sprintf("%s: %v", pathErr.Op, pathErr.Err)
	default:
		c.Reason = err.Error()
	}
	k.tell(func(u *use) { u.Cause = c })
	k.note(c.Reason)
	return 125
}

// hear passes signals on. A stop that comes with a request to save puts the job
// away instead.
func (k *keeper) hear(sig chan os.Signal) {
	for s := range sig {
		o := order{Signal: int(s.(syscall.Signal))}
		if k.p.Save != "" && s == syscall.SIGTERM {
			if err := os.Remove(filepath.Join(k.p.Save, contract.CheckpointWanted)); err == nil {
				o = order{Freeze: true}
			}
		}
		k.mu.Lock()
		running := k.send != nil
		k.leaving = true
		k.mu.Unlock()
		if running {
			k.order(o)
			continue
		}
		k.leave(o)
	}
}

// leave ends on a stop while nothing of the job runs, so that there is nothing
// to lose: an earlier save stands.
func (k *keeper) leave(o order) {
	_ = os.Remove(k.p.Disk)
	if o.Freeze {
		k.tell(func(u *use) { u.Over, u.Away = true, true })
		os.Exit(Moved)
	}
	os.Exit(128 + o.Signal)
}

// badSave is why a save can't be used here, however often it is tried.
type badSave struct{ error }

func (e badSave) Unwrap() error { return e.error }

// yields lets others go before the guest, while the worker asks for that. Its
// processors are not this process's, so doing it to this one isn't enough.
func (k *keeper) yields() {
	for low := false; ; time.Sleep(100 * time.Millisecond) { // a person's machine should feel free at once
		_, err := os.Stat(k.use + yieldWanted)
		k.mu.Lock()
		yield := k.yield
		k.mu.Unlock()
		if yield != nil && (err == nil) != low {
			low = !low
			if err := yield(low); err != nil {
				k.note("priority:", err)
			}
		}
	}
}

// wake makes the disk of a job that was put away, and has it see its folders
// where they were.
func wake(p *Plan, thaw []string) error {
	disk, err := os.OpenFile(p.Disk, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer disk.Close()
	var was saved
	for _, part := range thaw {
		f, err := os.Open(part)
		if err == nil {
			was, err = unpack(f, disk)
			f.Close()
		}
		if err != nil {
			return err
		}
	}
	switch err := disk.Close(); {
	case err != nil:
		return err
	case was.Donor != p.Donor.Machine:
		return badSave{errors.New("the machine its files come from is not here")}
	case len(was.Seen) != len(p.Folders):
		return badSave{errors.New("its folders are not the same")}
	}
	p.Folders = slices.Clone(p.Folders)
	for i := range p.Folders {
		p.Folders[i].Seen = was.Seen[i]
	}
	p.Notes, p.About.UID, p.About.GID, p.About.Groups, p.About.Host = was.Notes, was.UID, was.GID, was.Groups, was.Host
	return nil
}

// run is one life of the guest. up says whether the job got to run in it.
func (k *keeper) run(thaw []string) (code int, up bool, err error) {
	p := k.p
	_ = os.Remove(p.Disk)
	defer os.Remove(p.Disk)
	if thaw != nil {
		err = wake(&p, thaw)
	} else {
		err = clone(filepath.Join(p.Dir, blank), p.Disk)
	}
	if err != nil {
		return 0, false, err
	}
	program, err := os.ReadFile(programPath(p.Dir, p.About.Program))
	if err != nil {
		return 0, false, err
	}
	if sum := sha256.Sum256(program); hex.EncodeToString(sum[:]) != p.About.Program {
		return 0, false, errors.New("the guest's program on this machine isn't the donor's")
	}
	free, total, err := probe.FreeRAM()
	if err != nil {
		return 0, false, err
	}
	// What is free now is the most it may take: only pages it touches are
	// really taken.
	memory := max(min(free, total*3/4), 1<<30)
	if p.Limit != 0 {
		memory = min(p.Limit+1<<30, total*7/8) // the guest's own needs come on top
	}
	q := begin{Limit: p.Limit, Now: time.Now().UnixNano(), Bring: p.Collect, Notes: p.Notes, Bare: runtime.GOOS == "linux", Save: p.Save != "", Thaw: thaw != nil,
		Child: body.Child{Net: p.Network, Path: p.Command[0], Argv: p.Command, Cwd: p.Workdir, Umask: p.About.Umask,
			UID: p.About.UID, GID: p.About.GID, Groups: p.About.Groups, Host: p.About.Host}}
	for name, v := range p.Env {
		q.Child.Env = append(q.Child.Env, name+"="+v)
	}
	slices.Sort(q.Child.Env)
	var shares []body.Share
	for i, f := range p.Folders {
		if shares = append(shares, body.Share{Path: f.Path, ReadOnly: i > 0}); f.Own {
			q.Own = append(q.Own, f.Seen)
		}
	}
	if p.Saves != "" {
		q.Saves, q.Theirs = p.Saves, strconv.Itoa(len(shares))
		shares = append(shares, body.Share{Path: p.Saves})
	}
	uses, err := opens(p.Cache)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = os.Remove(uses.Name()); uses.Close() }()
	shares = append(shares, body.Share{Path: p.Cache, ReadOnly: true})
	if q.Bare {
		shares = nil
	}
	disk, err := os.Open(p.Disk)
	if err != nil {
		return 0, false, err
	}
	defer disk.Close()
	about := saved{Donor: p.Donor.Machine, UID: p.About.UID, GID: p.About.GID, Groups: p.About.Groups, Host: p.About.Host, Notes: p.Notes}
	for _, f := range p.Folders {
		about.Seen = append(about.Seen, f.Seen)
	}
	cs := &copies{k: k, at: p.Disk + ".copy", about: about}
	if thaw != nil && cs.since(disk) != nil {
		cs.last = nil // the next save is a whole one
	}
	if p.Copies {
		if err := k.out.hold(p.Disk + ".out"); err != nil {
			return 0, false, err
		}
		defer func() {
			if up {
				err = errors.Join(err, k.out.over())
			} else {
				err = errors.Join(err, k.out.all())
			}
		}()
	}
	if thaw != nil {
		if err := k.out.catchUp(p.Save); err != nil {
			return 0, false, err
		}
	}
	over := make(chan struct{})
	defer close(over)
	g, err := body.Boot(p.Dir, program, body.Machine{CPUs: p.CPUs, Memory: memory &^ (1<<21 - 1), Shares: shares, Disk: p.Disk, Network: p.Network})
	if err != nil {
		return 0, false, err
	}
	defer g.Close()
	defer giveBack(Open(p.Donor), p.Loans)
	_ = os.Remove(p.Disk) // it is open where it is needed; its room is free again when that ends
	k.mu.Lock()
	k.yield = g.Yield
	k.mu.Unlock()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	go func() { g.Wait(); cancel(errors.New("the guest stopped")) }()
	d := Open(p.Donor).of(p.Loans)
	fc, err := dial(g, hello{Files: true})
	if err != nil {
		return 0, false, err
	}
	defer fc.Close()
	srv := rpc.NewServer()
	shelf := newShelf(ctx, d, p)
	shelf.uses = uses
	if p.Known != "" {
		if err := shelf.remember(p.Known); err != nil {
			return 0, false, err
		}
	}
	shelf.lost = func(err error) { cancel(err); g.Close() }
	go d.keep(ctx, shelf.lost)
	for _, r := range p.Roots { // without it the job would find another program or none
		if l, err := shelf.list(r); err != nil || l.Err != 0 || l.Broken() != "" {
			return 0, false, cause("donor_lost", "its environment isn't there")
		}
	}
	results := &back{p: p}
	if err := srv.RegisterName("Files", &files{shelf, results, len(shares) - 1}); err != nil {
		return 0, false, err
	}
	go results.serve(srv, fc)
	c, err := dial(g, hello{})
	if err != nil {
		return 0, false, err
	}
	out := gob.NewEncoder(c)
	if err := out.Encode(q); err != nil {
		return 0, false, err
	}
	k.mu.Lock()
	k.send = func(o order) { _ = out.Encode(o) }
	for _, o := range k.early {
		k.send(o)
		k.asked = &o
	}
	k.early = nil
	k.mu.Unlock()
	defer func() { k.mu.Lock(); k.send = nil; k.mu.Unlock() }()
	hears := &listener{Reader: c}
	go hears.watch(over, func() {
		cancel(cause("guest_failed", fmt.Sprintf("its guest hung: it said nothing for %s", silence)))
		g.Close()
	})
	in := gob.NewDecoder(hears)
	for {
		var m said
		if err := in.Decode(&m); err != nil {
			if cerr := context.Cause(ctx); cerr != nil {
				err = cerr
			}
			return 0, up, err
		}
		switch {
		case m.Can != nil:
			cs.about.Needs = append(m.Can, filesOf(p.Donor))
		case m.Up:
			up = true
			if p.Copies {
				go cs.ask(over)
			}
		case m.Out != nil:
			if err := k.out.write(int(m.Out.FD), m.Out.Data); err != nil {
				return 0, up, fmt.Errorf("its output: %w", err)
			}
		case m.Use != nil:
			k.tell(func(u *use) { u.RAM, u.CPU = max(u.RAM, cmp.Or(g.Memory(), m.Use.RAM)), m.Use.CPU })
		case m.Notes != nil:
			if os.WriteFile(k.p.Notes+".new", m.Notes, 0o600) == nil {
				_ = os.Rename(k.p.Notes+".new", k.p.Notes)
			}
		case m.Stays != "":
			if err := os.WriteFile(filepath.Join(p.Save, contract.CheckpointRefused), []byte(m.Stays), 0o600); err != nil {
				return 0, up, err
			}
		case m.Held || m.NoCopy != "":
			cs.held(disk, m, func() { k.order(order{Go: true}) })
		case m.End != nil && m.End.Closed:
			return 0, up, unsuited(m.End.Why)
		case m.End != nil && m.End.Why != "":
			err := errors.New(m.End.Why)
			if cerr := context.Cause(ctx); cerr != nil {
				err = cerr
			} else if thaw != nil && !up {
				err = badSave{err}
			}
			return 0, up, err
		case m.End != nil && m.End.Frozen != nil:
			cs.wait()
			cs.asked = time.Now()
			g.Close()
			g.Wait()
			if err := disk.Sync(); err != nil {
				return 0, up, err
			}
			if err := cs.write(disk, m.Free, k.out.at()); err != nil {
				return 0, up, err
			}
			k.tell(func(u *use) { u.Over, u.Away = true, true })
			return Moved, up, nil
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
	k.tell(func(u *use) { u.OOM, u.Limit, u.Late, u.Over = m.OOM, m.Limit, late, true })
	if m.End.Code == 0 && s.job.Kind != "" {
		short, stop := context.WithTimeout(context.Background(), 5*time.Second)
		_ = d.call(short, routeUsed, s.missed(m.Opened), nil)
		stop()
	}
}

// keep renews until the job ends or the donor confirms a loan is gone.
// A transport failure can still clear on the next renewal.
func (d *Donor) keep(ctx context.Context, lost func(error)) {
	if len(d.loans) == 0 {
		return
	}
	for {
		short, stop := context.WithTimeout(ctx, 10*time.Second)
		err := d.renew(short, d.loans)
		stop()
		var known *contract.CauseError
		if lost != nil && errors.As(err, &known) && known.Cause.Code == "donor_lost" {
			lost(err)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * contract.BodyPeriod):
		}
	}
}

// silence is how long a guest may say nothing while someone listens. It speaks twice
// a second whatever its job does, also while that is saved, and only a guest that
// hangs is silent for long. One that gets little of a busy machine is late by seconds.
var silence = 2 * time.Minute

// listener hears a guest, and notices one that went silent.
type listener struct {
	io.Reader
	on atomic.Bool  // someone waits for a word
	n  atomic.Int32 // for how many looks
}

func (l *listener) Read(b []byte) (int, error) {
	l.n.Store(0)
	l.on.Store(true)
	defer l.on.Store(false)
	return l.Reader.Read(b)
}

// watch calls lost once the guest has been silent too long. It counts its own looks,
// not the time: they stop when this machine sleeps or this process stands still.
func (l *listener) watch(over <-chan struct{}, lost func()) {
	const looks = 120
	t := time.NewTicker(silence / looks)
	defer t.Stop()
	for {
		select {
		case <-over:
			return
		case <-t.C:
		}
		if l.on.Load() && l.n.Add(1) > looks {
			lost()
			return
		}
	}
}

func dial(g *body.Own, h hello) (io.ReadWriteCloser, error) {
	c, err := g.Dial()
	if err != nil {
		return nil, err
	}
	return c, gob.NewEncoder(c).Encode(h)
}
