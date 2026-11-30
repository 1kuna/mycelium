package myce

import (
	"context"
	"sync"
)

// workerAwake joins queue permission with fresh local availability. The
// availability loop can release power independently of a blocked check-in.
type workerAwake struct {
	mu           sync.Mutex
	stop         context.Context
	availability *availabilityMonitor
	power        *workerPower
	lending      bool
	set          func(bool) bool
	held         bool
}

func (a *workerAwake) permit(lending bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.lending = lending
	a.syncLocked()
}

func (a *workerAwake) refresh() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.syncLocked()
}

func (a *workerAwake) syncLocked() {
	if a.set == nil {
		return
	}
	s := a.availability.snapshot()
	powered := s.Signals.Power == "ac" || s.Signals.Power == "desktop"
	fresh := s.AgeSeconds >= 0 && s.AgeSeconds < s.Probe.freshness().Seconds()
	a.held = a.set(a.stop.Err() == nil && a.lending && !a.power.snapshot().sleeping() && s.Available && fresh && powered)
}

func (a *workerAwake) report() *bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.set == nil {
		return nil
	}
	held := a.held
	return &held
}
