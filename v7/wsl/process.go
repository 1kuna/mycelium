package wsl

import (
	"context"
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

func (p *process) Terminate() error           { return p.control("terminate", false) }
func (p *process) Kill() error                { return p.control("kill", false) }
func (p *process) Freeze() error              { return p.control("freeze", false) }
func (p *process) Thaw(background bool) error { return p.control("thaw", background) }
