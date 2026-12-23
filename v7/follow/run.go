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
	"slices"
	"strconv"
	"strings"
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
	Child body.Child
	Binds [][2]string // share number, path
	Own   []string    // shown through the view, written on the disk
	Bring []string    // what to put back in share 0, the work folder
	Notes string
	Intel bool
	Now   int64
	Try   bool // only say whether Intel programs can run
}

// said is one thing a guest reports.
type said struct {
	Out    *body.Out
	Use    *use
	End    *body.Ending
	Notes  []byte // the progress file
	Opened []string
	OOM    bool
}

// files answers a guest from the shelf.
type files struct{ s *shelf }

func (f *files) List(p string, l *body.Listing) error {
	got, err := f.s.list(p)
	if err == nil {
		*l = *got
	}
	return err
}

func (f *files) Place(q [2]string, name *string) (err error) {
	if i := f.s.own(q[0]); i >= 0 {
		*name = strconv.Itoa(i) + strings.TrimPrefix(q[0], f.s.job.Own[i])
		return nil
	}
	n, err := f.s.place(q[0], q[1])
	*name = filepath.Join(strconv.Itoa(len(f.s.job.Own)+len(f.s.job.Shares)), n)
	return err
}

// Main runs one job in a guest of its own and ends as the job ended.
func Main(args []string) int {
	if len(args) != 2 {
		return 2
	}
	var last use
	tell := func() {
		b, _ := json.Marshal(last)
		if os.WriteFile(args[1]+".new", b, 0o600) == nil {
			_ = os.Rename(args[1]+".new", args[1])
		}
	}
	tell()
	fail := func(code string, err error) int {
		last.Cause = &contract.Cause{Operation: "follow", Class: "host", Code: code, Reason: err.Error()}
		var known *contract.CauseError
		if errors.As(err, &known) {
			last.Cause = &known.Cause
		}
		tell()
		fmt.Fprintln(os.Stderr, "myce:", err)
		return 125
	}
	var p Plan
	b, err := os.ReadFile(args[0])
	if err == nil {
		err = json.Unmarshal(b, &p)
	}
	if err != nil {
		return fail("guest_failed", err)
	}
	_ = os.Remove(args[0])
	var program []byte
	if body.Virtual {
		if program, err = os.ReadFile(programPath(p.Dir, p.About.Program)); err != nil {
			return fail("guest_failed", err)
		}
	}
	free, total, err := probe.FreeRAM()
	if err != nil {
		return fail("guest_failed", err)
	}
	// What is free now is the most it may take: only pages it touches are
	// really taken.
	memory := max(min(free, total*3/4), p.Memory, 1<<30)
	if p.Limit != 0 {
		memory = min(max(p.Limit, 512<<20), total*3/4)
	}
	var shares []body.Share
	for i, o := range p.Own {
		shares = append(shares, body.Share{Path: o, ReadOnly: i > 0})
	}
	shares = append(append(shares, p.Shares...), body.Share{Path: p.Cache, ReadOnly: true})
	if body.Virtual {
		_ = os.Remove(p.Disk)
		err = clone(filepath.Join(p.Dir, blank), p.Disk)
	} else if err = os.Mkdir(p.Disk, 0o700); err == nil {
		defer clear(p.Disk)
	}
	if err != nil {
		return fail("guest_failed", err)
	}
	g, err := body.Boot(p.Dir, program, body.Machine{CPUs: p.CPUs, Memory: memory &^ (1<<21 - 1), Shares: shares, Disk: p.Disk, Network: p.Network, Intel: p.Intel, Translator: p.Translator, Kept: p.Kept})
	if body.Virtual {
		_ = os.Remove(p.Disk) // the guest has it open; its room is free again when it ends
	}
	if err != nil {
		return fail("guest_failed", err)
	}
	defer g.Close()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	go func() { g.Wait(); cancel(fmt.Errorf("the guest stopped: %s", g.Said())) }()
	d := Open(p.Donor)
	fc, err := dial(g, hello{Run: "job", Job: true, Files: true})
	if err != nil {
		return fail("guest_failed", err)
	}
	srv := rpc.NewServer()
	shelf := newShelf(ctx, d, p)
	if err := shelf.remember(p.Known); err != nil {
		return fail("guest_failed", err)
	}
	shelf.lost = func(err error) { cancel(err); g.Close() }
	if err := srv.RegisterName("Files", &files{shelf}); err != nil {
		return fail("guest_failed", err)
	}
	go srv.ServeConn(fc)
	c, err := dial(g, hello{Run: "job", Job: true})
	if err != nil {
		return fail("guest_failed", err)
	}
	q := begin{Now: time.Now().UnixNano(), Intel: p.Intel, Own: p.Own, Bring: p.Collect, Notes: p.Notes, Child: body.Child{Whole: true, Net: p.Network, Path: p.Command[0], Argv: p.Command, Cwd: p.Workdir, Umask: 0o022,
		UID: p.About.UID, GID: p.About.GID, Groups: p.About.Groups, Uname: p.About.Uname}}
	for k, v := range p.Env {
		q.Child.Env = append(q.Child.Env, k+"="+v)
	}
	slices.Sort(q.Child.Env)
	for i, s := range p.Shares {
		q.Binds = append(q.Binds, [2]string{strconv.Itoa(len(p.Own) + i), s.Path})
	}
	out := gob.NewEncoder(c)
	if err := out.Encode(q); err != nil {
		g.Close()
		<-ctx.Done()
		return fail("guest_failed", errors.Join(err, context.Cause(ctx)))
	}
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	go func() {
		for s := range sig {
			_ = out.Encode(int(s.(syscall.Signal)))
		}
	}()
	in := gob.NewDecoder(c)
	for {
		var m said
		if err := in.Decode(&m); err != nil {
			if cerr := context.Cause(ctx); cerr != nil {
				err = cerr
			}
			return fail("guest_failed", err)
		}
		switch {
		case m.Out != nil:
			w := os.Stdout
			if m.Out.FD == 2 {
				w = os.Stderr
			}
			_, _ = w.Write(m.Out.Data)
		case m.Use != nil:
			last.RAM, last.CPU = max(last.RAM, m.Use.RAM), m.Use.CPU
			tell()
		case m.Notes != nil:
			if os.WriteFile(p.Notes+".new", m.Notes, 0o600) == nil {
				_ = os.Rename(p.Notes+".new", p.Notes)
			}
		case m.End != nil:
			if m.End.Why != "" {
				return fail("guest_failed", errors.New(m.End.Why))
			}
			last.OOM = m.OOM && m.End.Signal == int(syscall.SIGKILL)
			shelf.mu.Lock()
			last.Late = shelf.late
			shelf.mu.Unlock()
			tell()
			if m.End.Code == 0 {
				short, stop := context.WithTimeout(context.Background(), 5*time.Second)
				_ = d.call(short, routeUsed, shelf.missed(m.Opened), nil)
				stop()
			}
			return m.End.Code
		}
	}
}

// try starts a guest and has it get ready for Intel programs.
func try(l *Lane) error {
	if err := os.MkdirAll(l.State, 0o700); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(l.State, "try-")
	if err != nil {
		return err
	}
	defer clear(dir)
	g, err := body.Boot(l.State, nil, body.Machine{Disk: dir, Intel: true, Translator: l.Translator, Kept: dir})
	if err != nil {
		return err
	}
	defer g.Close()
	c, err := dial(g, hello{Run: "job", Job: true})
	if err == nil {
		err = gob.NewEncoder(c).Encode(begin{Try: true})
	}
	var m said
	if err == nil {
		err = gob.NewDecoder(c).Decode(&m)
	}
	if err == nil && m.End.Why != "" {
		err = errors.New(m.End.Why)
	}
	return err
}

// clear removes what a job left, folders it closed included.
func clear(dir string) {
	_ = filepath.WalkDir(dir, func(p string, e os.DirEntry, _ error) error {
		if e != nil && e.IsDir() {
			_ = os.Chmod(p, 0o700) // before it is read
		}
		return nil
	})
	_ = os.RemoveAll(dir)
}

func dial(g *body.Own, h hello) (io.ReadWriteCloser, error) {
	c, err := g.Dial()
	if err != nil {
		return nil, err
	}
	return c, gob.NewEncoder(c).Encode(h)
}
