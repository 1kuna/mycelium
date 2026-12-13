package shared

import (
	"sync"
	"time"
)

// The independent timer can fence a blocked Ready loop. Only the owner
// arms deadlines. Neither peer traffic nor a client's timeout renews one.
type progress struct {
	mu        sync.Mutex
	cfg       Config
	done      chan struct{}
	local     time.Time
	private   time.Time
	applying  time.Time
	agreement time.Time
	commit    time.Time
	pending   uint64
}

func (p *progress) start(cfg Config) {
	p.cfg = cfg
	p.done = make(chan struct{})
	interval := max(time.Nanosecond, min(cfg.LocalTimeout, cfg.CommitTimeout)/4)
	tick := cfg.Clock.After(interval)
	go func() {
		for {
			select {
			case <-p.done:
				return
			case <-tick:
				if p.stopped() {
					return
				}
				tick = cfg.Clock.After(interval)
			}
		}
	}()
}

func (p *progress) withdraw() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.disconnect()
}

func (p *progress) disconnect() {
	select {
	case <-p.done:
	default:
		close(p.done)
		p.cfg.Disconnect()
	}
}

func (p *progress) stopped() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.check(p.cfg.Clock.Now())
}

func (p *progress) check(now time.Time) bool {
	select {
	case <-p.done:
		return true
	default:
	}
	for _, start := range [...]time.Time{p.local, p.private, p.applying} {
		if !start.IsZero() && now.Sub(start) >= p.cfg.LocalTimeout {
			p.disconnect()
			return true
		}
	}
	if !p.agreement.IsZero() && !now.Before(p.agreement) || p.pending != 0 && !now.Before(p.commit) {
		p.disconnect()
		return true
	}
	return false
}

func (p *progress) begin() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Clock.Now()
	if p.check(now) {
		return ErrWithdrawn
	}
	p.local = now
	return nil
}

func (p *progress) end() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.local = time.Time{}
}

func (p *progress) proposed(index uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending == 0 {
		p.pending = index
		// Count the whole turn including proposal admission or election.
		p.commit = p.local.Add(p.cfg.CommitTimeout)
	}
}

func (p *progress) committed(index uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if index >= p.pending {
		p.pending = 0
	}
}

func (p *progress) stepDown() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pending = 0
}

func (p *progress) advance(start *time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.cfg.Clock.Now()
	if !p.check(now) && !start.IsZero() {
		*start = now
	}
}
