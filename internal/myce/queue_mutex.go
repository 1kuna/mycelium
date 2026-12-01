package myce

import (
	"sync"
	"sync/atomic"
	"time"
)

// queueMutex guards the live state. A writer holds the turn for a whole write
// group, including while it drops the physical lock to encode and commit.
// Direct lockers take the same turn, so they never see a group half-applied.
type queueMutex struct {
	turn     turnLock
	mu       sync.RWMutex
	pressure atomic.Pointer[queuePressure]
	control  *controlClock // Set before the queue is published; injected decision clock.
	// Protected by mu. Raw readers wait for the writer's journal to be
	// published or undone. Immutable committed views bypass this barrier.
	committing chan struct{}

	// Configure only while the queue is idle. The callback must not reenter
	// the queue. Concurrent readers count as one occupied interval.
	observeHold func(time.Duration)
	observation sync.Mutex
	occupants   int
	occupiedAt  time.Time

	// Liveness evidence for waiting clients: releases only advance, and waiting
	// counts callers blocked in Lock/RLock.
	releases atomic.Uint64
	waiting  atomic.Int64
}

// QueueProgress lets a client tell a slow queue from a stalled one. Releases
// that advance, or nobody waiting, is progress; a constant count while callers
// wait means one holder has kept the queue for the whole interval.
type QueueProgress struct {
	Releases uint64  `json:"releases"`
	Waiting  int64   `json:"waiting"`
	P99MS    float64 `json:"p99_ms"` // completed requests, excluding ping
}

// A one-slot channel: a goroutine waiting for the turn is durably blocked,
// which synctest bubbles and the writer queue both rely on.
type turnLock struct {
	once sync.Once
	ch   chan struct{}
}

func (t *turnLock) slot() chan struct{} {
	t.once.Do(func() { t.ch = make(chan struct{}, 1) })
	return t.ch
}
func (t *turnLock) Lock()   { t.slot() <- struct{}{} }
func (t *turnLock) Unlock() { <-t.slot() }
func (t *turnLock) TryLock() bool {
	select {
	case t.slot() <- struct{}{}:
		return true
	default:
		return false
	}
}

func (m *queueMutex) progress() QueueProgress {
	return QueueProgress{Releases: m.releases.Load(), Waiting: max(0, m.waiting.Load())}
}

func (m *queueMutex) Lock() {
	m.waiting.Add(1)
	p, w := m.waitPressure()
	m.turn.Lock()
	m.mu.Lock()
	m.waiting.Add(-1)
	m.acquired(p, w)
}

func (m *queueMutex) acquired(p *queuePressure, w *queuePressureWait) {
	if m.control != nil {
		m.control.begin()
	}
	if p == nil {
		p = m.pressure.Load()
	}
	if p != nil {
		p.acquired(w)
	}
	m.enter()
}

func (m *queueMutex) released(unlock func()) {
	m.releases.Add(1)
	m.leave()
	if p := m.pressure.Load(); p != nil {
		p.release()
	}
	if m.control != nil {
		m.control.end(unlock)
	} else {
		unlock()
	}
}

func (m *queueMutex) Unlock() {
	m.released(m.mu.Unlock)
	m.turn.Unlock()
}

func (m *queueMutex) RLock() {
	m.waiting.Add(1)
	p, w := m.waitPressure()
	m.mu.RLock()
	for m.committing != nil {
		done := m.committing
		m.mu.RUnlock()
		<-done
		m.mu.RLock()
	}
	m.waiting.Add(-1)
	m.acquired(p, w)
}

func (m *queueMutex) RUnlock() { m.released(m.mu.RUnlock) }

func (m *queueMutex) TryLock() bool {
	if !m.turn.TryLock() {
		return false
	}
	if !m.mu.TryLock() {
		m.turn.Unlock()
		return false
	}
	m.acquired(nil, nil)
	return true
}

func (m *queueMutex) TryRLock() bool {
	if !m.mu.TryRLock() {
		return false
	}
	if m.committing != nil {
		m.mu.RUnlock()
		return false
	}
	m.acquired(nil, nil)
	return true
}

// Drop the physical lock, keeping the writer turn. No other writer can
// invalidate the prepared rows. A reader of mutable state waits while a
// speculative journal is live.
func (m *queueMutex) commitOutsideLock(speculative bool, work func() error) error {
	if speculative {
		m.committing = make(chan struct{})
	}
	m.leave()
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		if m.committing != nil {
			close(m.committing)
			m.committing = nil
		}
		m.enter()
	}()
	return work()
}

// Installation is fenced by the underlying writer lock. A caller that began
// before installation rechecks after acquiring, so every release has an enter.
func (m *queueMutex) enablePressure(clock Clock) *queuePressure {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p := m.pressure.Load(); p != nil {
		return p
	}
	p := &queuePressure{clock: clock, waiting: make(map[*queuePressureWait]time.Time)}
	m.pressure.Store(p)
	return p
}

func (m *queueMutex) waitPressure() (*queuePressure, *queuePressureWait) {
	p := m.pressure.Load()
	if p == nil {
		return nil, nil
	}
	return p, p.wait()
}

func (m *queueMutex) enter() {
	if m.observeHold == nil {
		return
	}
	m.observation.Lock()
	defer m.observation.Unlock()
	if m.occupants == 0 {
		m.occupiedAt = time.Now()
	}
	m.occupants++
}

func (m *queueMutex) leave() {
	if m.observeHold == nil {
		return
	}
	m.observation.Lock()
	defer m.observation.Unlock()
	m.occupants--
	if m.occupants == 0 {
		m.observeHold(time.Since(m.occupiedAt))
	}
}
