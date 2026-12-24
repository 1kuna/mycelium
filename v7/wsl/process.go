package wsl

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"mycelium/v7/contract"
)

type process struct {
	call     guestCall
	lifetime context.Context
	clock    contract.Clock
	id       string
	custody  contract.Custody
	finished chan struct{}
	exit     contract.Exit

	mu      sync.Mutex
	started time.Time
	last    contract.AttemptReading
	liveAt  time.Time // freshness of the bridge's exact process proof
}

func newProcess(ctx context.Context, call guestCall, clock contract.Clock, id string, c contract.Custody) *process {
	return &process{call: call, lifetime: ctx, clock: clock, id: id, custody: c, finished: make(chan struct{})}
}

func (p *process) Ref() contract.AttemptRef  { return p.custody.Ref }
func (p *process) Custody() contract.Custody { return p.custody }

// ExitReceipt names the bridge record to collect once settlement is durable.
func (p *process) ExitReceipt() string { return p.id }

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
	return !p.liveAt.IsZero() && p.clock.Now().Sub(p.liveAt) <= time.Second
}

func (p *process) Reading() (contract.AttemptReading, error) {
	select {
	case <-p.finished:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.last, nil
	default:
	}
	ctx, cancel := context.WithTimeout(p.lifetime, time.Second)
	defer cancel()
	var reading Reading
	at := p.clock.Now()
	if err := p.call(ctx, "Reading", p.id, &reading); err != nil {
		return contract.AttemptReading{Ref: p.Ref()}, err
	}
	for _, sample := range []map[string]uint64{reading.Attempt.Footprint, reading.Attempt.HighWater} {
		if ram, ok := sample["ram"]; ok {
			sample[RAMPool] = ram
		}
	}
	p.mu.Lock()
	p.started, p.last = reading.Started, reading.Attempt
	if reading.LiveTree {
		p.liveAt = at
	} else {
		p.liveAt = time.Time{}
	}
	p.mu.Unlock()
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
	ctx, cancel := context.WithTimeout(p.lifetime, time.Second)
	defer cancel()
	return p.call(ctx, "Control", Control{p.id, action, background}, new(bool))
}

func (p *process) Terminate() error                    { return p.control("terminate", false) }
func (p *process) Kill() error                         { return p.control("kill", false) }
func (p *process) Freeze() error                       { return p.control("freeze", false) }
func (p *process) Thaw(background bool) error          { return p.control("thaw", background) }
func (p *process) Background(on bool, _ float64) error { return p.control("background", on) }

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
		err := p.call(p.lifetime, "Wait", p.id, &exit)
		if err == nil {
			p.exit = exit
			break
		}
		if !transportError(err) {
			// A missing bridge record proves nothing about Linux custody.
			return
		}
		select {
		case <-p.lifetime.Done():
			return
		case <-time.After(time.Second):
		}
	}
	_, _ = p.Reading()
	settled = true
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
