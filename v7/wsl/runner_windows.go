package wsl

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

type Runner struct {
	Native contract.Runner
	Guest  *Client
	Clock  contract.Clock
}

func (r *Runner) Start(ctx context.Context, local contract.ProcessSpec) (contract.Process, error) {
	if local.Target.OS != "linux" {
		return r.Native.Start(ctx, local)
	}
	s := local
	s.Dirs, s.Workdir = r.Guest.dirs(s.Dirs), r.Guest.translate(s.Workdir)
	s.Record, s.Logs = nil, nil
	s.Env = maps.Clone(local.Env)
	for k, v := range s.Env {
		s.Env[k] = r.Guest.translate(v)
	}
	s.Command = append([]string(nil), s.Command...)
	for i, arg := range s.Command {
		s.Command[i] = r.Guest.translate(arg)
	}
	id := rand.Text()
	c, err := startGuest(ctx, r.Guest.Call, Begin{ID: id, Spec: s}, local)
	if err != nil {
		return nil, err
	}
	return r.process(c, id, local.Logs, 0), nil
}

func (r *Runner) Adopt(ctx context.Context, c contract.Custody, logs io.Writer, from int64) (contract.Process, error) {
	if !strings.HasPrefix(c.Group, groupPrefix) {
		return r.Native.Adopt(ctx, c, logs, from)
	}
	id := rand.Text()
	if err := r.Guest.Call(ctx, "Adopt", Resume{id, r.Guest.custody(c)}, new(bool)); err != nil {
		return nil, err
	}
	return r.process(c, id, logs, from), nil
}

func (r *Runner) Exited(c contract.Custody) bool {
	if !strings.HasPrefix(c.Group, groupPrefix) {
		return r.Native.(interface{ Exited(contract.Custody) bool }).Exited(c)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var exited bool
	return r.Guest.Call(ctx, "Exited", r.Guest.custody(c), &exited) == nil && exited
}

type process struct {
	conn     *Client
	clock    contract.Clock
	id       string
	custody  contract.Custody
	finished chan struct{}
	exit     contract.Exit

	mu      sync.Mutex
	started time.Time
	last    contract.AttemptReading
	kill    killRequest
	issue   string
	lost    bool
	liveAt  time.Time // freshness of the bridge's exact process proof
}

func (r *Runner) process(c contract.Custody, id string, logs io.Writer, from int64) *process {
	p := &process{conn: r.Guest, clock: r.Clock, id: id, custody: c, finished: make(chan struct{})}
	go p.watch(logs, from)
	return p
}

func (p *process) watch(logs io.Writer, from int64) {
	drain := make(chan struct{})
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		if logs != nil {
			tailLogs(filepath.Join(p.custody.Dirs.Root, "output.log"), logs, from, drain)
		}
	}()
	settled := false
	defer func() {
		close(drain)
		<-drained
		if settled {
			close(p.finished)
		}
	}()
	for {
		var exit contract.Exit
		err := p.conn.Call(p.conn.lifetime, "Wait", p.id, &exit)
		if err == nil {
			p.exit = exit
			break
		}
		if !transportError(err) {
			// Re-adoption after a worker restart can recover the bridge.
			p.mu.Lock()
			p.lost = true
			p.mu.Unlock()
			return
		}
		select {
		case <-p.conn.lifetime.Done():
			return
		case <-time.After(time.Second):
		}
	}
	_, _ = p.Reading()
	settled = true
	ctx, cancel := context.WithTimeout(p.conn.lifetime, time.Second)
	defer cancel()
	_ = p.conn.Call(ctx, "Forget", p.id, new(bool))
}

func tailLogs(path string, logs io.Writer, from int64, drain <-chan struct{}) {
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	read := func() {
		f, err := os.Open(path)
		if err != nil {
			return
		}
		defer f.Close()
		if _, err := f.Seek(from, io.SeekStart); err != nil {
			return
		}
		n, _ := io.Copy(logs, f)
		from += n
	}
	for {
		select {
		case <-tick.C:
			read()
		case <-drain:
			read()
			return
		}
	}
}

func (p *process) Ref() contract.AttemptRef  { return p.custody.Ref }
func (p *process) Custody() contract.Custody { return p.custody }
func (p *process) Started() (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.started, !p.started.IsZero()
}

// LiveTree uses the proof obtained with the latest guest reading, so
// building a check-in does not wait on the bridge under the worker lock.
func (p *process) LiveTree() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.lost && p.kill.issue(p.issue) == "" && !p.liveAt.IsZero() && p.clock.Now().Sub(p.liveAt) <= time.Second
}

func (p *process) CustodyIssue() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lost {
		return contract.CustodyAdoptionFailed
	}
	return p.kill.issue(p.issue)
}

func (p *process) Reading() (contract.AttemptReading, error) {
	select {
	case <-p.finished:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.last, nil
	default:
	}
	ctx, cancel := context.WithTimeout(p.conn.lifetime, time.Second)
	defer cancel()
	var reading Reading
	at := p.clock.Now()
	if err := p.conn.Call(ctx, "Reading", p.id, &reading); err != nil {
		p.mu.Lock()
		p.issue, p.liveAt = contract.CustodyProofFailed, time.Time{}
		p.mu.Unlock()
		return contract.AttemptReading{Ref: p.Ref()}, err
	}
	for _, sample := range []map[string]uint64{reading.Attempt.Footprint, reading.Attempt.HighWater} {
		if ram, ok := sample["ram"]; ok {
			sample[RAMPool] = ram
		}
	}
	p.mu.Lock()
	p.started, p.last, p.issue = reading.Started, reading.Attempt, reading.CustodyIssue
	if reading.LiveTree {
		p.liveAt = at
	} else {
		p.liveAt = time.Time{}
	}
	p.mu.Unlock()
	if reading.CustodyIssue != "" {
		return reading.Attempt, errors.New("guest process custody unresolved")
	}
	return reading.Attempt, nil
}

func (p *process) Done() <-chan contract.Exit {
	ch := make(chan contract.Exit, 1)
	go func() {
		<-p.finished
		ch <- p.exit
	}()
	return ch
}

func (p *process) control(action string, background bool) error {
	select {
	case <-p.finished:
		return nil
	default:
	}
	ctx, cancel := context.WithTimeout(p.conn.lifetime, time.Second)
	defer cancel()
	return p.conn.Call(ctx, "Control", Control{p.id, action, background}, new(bool))
}

func (p *process) Terminate() error { return p.control("terminate", false) }
func (p *process) Kill() error {
	return p.kill.send(p.conn.lifetime, p.finished, func() error { return p.control("kill", false) })
}
func (p *process) Freeze() error              { return p.control("freeze", false) }
func (p *process) Thaw(background bool) error { return p.control("thaw", background) }
