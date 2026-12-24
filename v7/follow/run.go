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

// hello opens each of the two connections to a guest: one on which the guest
// asks for files, and one for the job itself.
type hello struct{ Files bool }

type begin struct {
	Child  body.Child
	Saves  string // where it saves, if anywhere, and which share that is here
	Theirs string
	Own    []string // the folders it writes in: shown through the view, written on the disk
	Bring  []string // what to put back in its work folder
	Notes  string
	Now    int64
	Limit  uint64 // the job's own, 0 for none
}

// order is what the job's guest is told while it runs.
type order struct {
	Signal int
	Now    int64 // the time, after a pause
}

// said is one thing a guest reports.
type said struct {
	Out    *body.Out
	Use    *use
	End    *body.Ending
	Notes  []byte // the progress file
	Opened []string
	OOM    bool
	Limit  bool // it was the job's own that it ran into
}

// files answers a guest from the shelf.
type files struct {
	s     *shelf
	shelf int // which of the guest's shares the shelf is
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
		*name = strconv.Itoa(i) + strings.TrimPrefix(q[0], f.s.job.Folders[i].Path)
		return nil
	}
	n, err := f.s.place(q[0], q[1])
	*name = filepath.Join(strconv.Itoa(f.shelf), n)
	return err
}

// keeper is the process around one job's guest.
type keeper struct {
	p     Plan
	use   string
	mu    sync.Mutex
	last  use
	send  func(order) // to the job, nil until it runs
	early []order
	pause func(bool) error // holds the job still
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

func (k *keeper) order(o order) {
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
	go k.hear(sig)
	go k.pauses()
	code, err := k.run()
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

// hear passes signals on.
func (k *keeper) hear(sig chan os.Signal) {
	for s := range sig {
		n := int(s.(syscall.Signal))
		k.mu.Lock()
		running := k.send != nil
		k.mu.Unlock()
		if running {
			k.order(order{Signal: n})
			continue
		}
		_ = os.Remove(k.p.Disk) // nothing has run yet, so there is nothing to lose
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
				k.order(order{Now: time.Now().UnixNano()}) // its clock stood still
				_ = os.Remove(k.use + pausedNow)
			}
		}
	}
}

// run is the guest's whole life.
func (k *keeper) run() (int, error) {
	p := k.p
	_ = os.Remove(p.Disk)
	defer os.Remove(p.Disk)
	if err := clone(filepath.Join(p.Dir, blank), p.Disk); err != nil {
		return 0, err
	}
	program, err := os.ReadFile(programPath(p.Dir, p.About.Program))
	if err != nil {
		return 0, err
	}
	if sum := sha256.Sum256(program); hex.EncodeToString(sum[:]) != p.About.Program {
		return 0, errors.New("the guest's program on this machine isn't the donor's")
	}
	free, total, err := probe.FreeRAM()
	if err != nil {
		return 0, err
	}
	// What is free now is the most it may take: only pages it touches are
	// really taken.
	memory := max(min(free, total*3/4), 1<<30)
	if p.Limit != 0 {
		memory = min(p.Limit+1<<30, total*7/8) // the guest's own needs come on top
	}
	q := begin{Limit: p.Limit, Now: time.Now().UnixNano(), Bring: p.Collect, Notes: p.Notes,
		Child: body.Child{Net: p.Network, Path: p.Command[0], Argv: p.Command, Cwd: p.Workdir, Umask: 0o022,
			UID: p.About.UID, GID: p.About.GID, Groups: p.About.Groups, Host: p.About.Host}}
	for name, v := range p.Env {
		q.Child.Env = append(q.Child.Env, name+"="+v)
	}
	slices.Sort(q.Child.Env)
	var shares []body.Share
	for i, f := range p.Folders {
		if shares = append(shares, body.Share{Path: f.Path, ReadOnly: i > 0}); f.Own {
			q.Own = append(q.Own, f.Path)
		}
	}
	if p.Saves != "" {
		q.Saves, q.Theirs = p.Saves, strconv.Itoa(len(shares))
		shares = append(shares, body.Share{Path: p.Saves})
	}
	uses, err := opens(p.Cache)
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.Remove(uses.Name()); uses.Close() }()
	shares = append(shares, body.Share{Path: p.Cache, ReadOnly: true})
	g, err := body.Boot(p.Dir, program, body.Machine{CPUs: p.CPUs, Memory: memory &^ (1<<21 - 1), Shares: shares, Disk: p.Disk, Network: p.Network})
	if err != nil {
		return 0, err
	}
	defer g.Close()
	defer giveBack(Open(p.Donor), p.Loans)
	_ = os.Remove(p.Disk) // it is open where it is needed; its room is free again when that ends
	k.mu.Lock()
	k.pause, k.yield = g.Pause, g.Yield
	k.mu.Unlock()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	go func() { g.Wait(); cancel(errors.New("the guest stopped")) }()
	d := Open(p.Donor).of(p.Loans)
	go d.keep(ctx)
	fc, err := dial(g, hello{Files: true})
	if err != nil {
		return 0, err
	}
	srv := rpc.NewServer()
	shelf := newShelf(ctx, d, p)
	shelf.uses = uses
	if err := shelf.remember(p.Known); err != nil {
		return 0, err
	}
	shelf.lost = func(err error) { cancel(err); g.Close() }
	if err := srv.RegisterName("Files", &files{shelf, len(shares) - 1}); err != nil {
		return 0, err
	}
	go srv.ServeConn(fc)
	c, err := dial(g, hello{})
	if err != nil {
		return 0, err
	}
	out := gob.NewEncoder(c)
	if err := out.Encode(q); err != nil {
		return 0, err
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
			return 0, err
		}
		switch {
		case m.Out != nil:
			w := os.Stdout
			if m.Out.FD == 2 {
				w = os.Stderr
			}
			if _, err := w.Write(m.Out.Data); err != nil {
				return 0, fmt.Errorf("its output: %w", err)
			}
		case m.Use != nil:
			k.tell(func(u *use) { u.RAM, u.CPU = max(u.RAM, cmp.Or(g.Memory(), m.Use.RAM)), m.Use.CPU })
		case m.Notes != nil:
			if os.WriteFile(k.p.Notes+".new", m.Notes, 0o600) == nil {
				_ = os.Rename(k.p.Notes+".new", k.p.Notes)
			}
		case m.End != nil && m.End.Closed:
			return 0, cause(contract.CauseGuestUnsuited, m.End.Why)
		case m.End != nil && m.End.Why != "":
			return 0, errors.New(m.End.Why)
		case m.End != nil:
			k.ended(shelf, d, m)
			return m.End.Code, nil
		}
	}
}

// ended keeps what this run teaches the next of its kind.
func (k *keeper) ended(s *shelf, d *Donor, m said) {
	s.mu.Lock()
	late := s.late
	s.mu.Unlock()
	k.tell(func(u *use) { u.OOM, u.Limit, u.Late, u.Over = m.OOM, m.Limit, late, true })
	if m.End.Code == 0 {
		short, stop := context.WithTimeout(context.Background(), 5*time.Second)
		_ = d.call(short, routeUsed, s.missed(m.Opened), nil)
		stop()
	}
}

// keep says that a job's loans are in use until ctx ends, and gives them back.
// When they are gone that matters only once the job asks for more.
func (d *Donor) keep(ctx context.Context) {
	for {
		short, stop := context.WithTimeout(ctx, 10*time.Second)
		_ = d.renew(short, d.loans)
		stop()
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * contract.BodyPeriod):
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
