package myce

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// queueMutex keeps observation at the mutex boundary, including direct locks
// and requestLock sections outside updateRequest. Writer turns are fair by class;
// lightweight fixture mutexes can omit telemetry wall-clock reads.
type queueMutex struct {
	mu       sync.RWMutex
	writers  queueWriters
	pressure atomic.Pointer[queuePressure]
	control  *controlClock // Set before the queue is published; injected decision clock.
	// Protected by mu. Raw readers wait for the writer's journal to be
	// published or undone. Immutable committed views bypass this barrier.
	committing chan struct{}

	// The writer owns this trace across physical unlock and reacquisition.
	traceTurns     bool // Set before publication.
	turn           queueTurnHold
	readerWaiters  atomic.Int64
	physicalWriter atomic.Uint64

	// Configure only while the queue is idle. The callback must not reenter
	// the queue. Concurrent readers count as one occupied interval, since a
	// writer waits for all of them, not the sum of their overlapping holds.
	observeHold func(time.Duration)
	observation sync.Mutex
	occupants   int
	occupiedAt  time.Time

	// Liveness evidence for waiting clients: releases only advance, and waiting
	// counts callers blocked in Lock/RLock. Two atomics; no lock, no history.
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

func (m *queueMutex) progress() QueueProgress {
	return QueueProgress{Releases: m.releases.Load(), Waiting: max(0, m.waiting.Load())}
}

func (m *queueMutex) Lock() {
	var pc uintptr
	if m.traceTurns {
		pc, _, _, _ = runtime.Caller(1)
	}
	m.lock(writerControl, pc)
}

func (m *queueMutex) lock(class queueWriterClass, pc uintptr) queueTurnWait {
	m.waiting.Add(1)
	p, w := m.waitPressure()
	var started time.Time
	if m.traceTurns {
		started = time.Now()
	}
	id, first, granted := m.writers.acquire(class, started)
	trace := m.lockPhysical(started, granted, id, first, pc)
	m.waiting.Add(-1)
	if m.control != nil {
		m.control.begin()
	}
	m.acquirePressure(p, w)
	m.enter()
	return trace
}

func (m *queueMutex) lockPhysical(started, granted time.Time, id, first uint64, pc uintptr) queueTurnWait {
	if !m.traceTurns {
		m.mu.Lock()
		return queueTurnWait{}
	}
	locking := time.Now()
	m.lockPhysicalFor(id)
	locked := time.Now()
	m.turn = queueTurnHold{id: id, pc: pc, started: granted, locked: locked, dispatch: locking.Sub(granted), physicalWait: locked.Sub(locking)}
	return queueTurnWait{first: first, last: id - 1, turn: id, writer: granted.Sub(started), dispatch: locking.Sub(granted), physical: locked.Sub(locking)}
}

func (m *queueMutex) Unlock() {
	turn := m.turn
	readersWaiting := m.readerWaiters.Load() > 0
	if m.traceTurns {
		turn.ended = time.Now()
		turn.physicalHold += turn.ended.Sub(turn.locked)
	}
	m.releases.Add(1)
	m.leave()
	if p := m.pressure.Load(); p != nil {
		p.release()
	}
	if m.control != nil {
		m.control.end(m.mu.Unlock)
	} else {
		m.mu.Unlock()
	}
	contended := m.writers.release()
	if m.traceTurns && (contended || readersWaiting || turn.ended.Sub(turn.started) >= slowQueueAttribution) {
		turn.log()
	}
}

func (m *queueMutex) RLock() {
	m.rlockTraced()
}

func (m *queueMutex) rlockTraced() (trace queueTurnWait) {
	if m.traceTurns {
		m.readerWaiters.Add(1)
		state := m.writers.owner.Load()
		trace.first = (state >> 1) + 1 - (state & 1)
		started := time.Now()
		defer func() {
			trace.last = m.writers.owner.Load() >> 1
			if trace.first > trace.last {
				trace.first = 0
			}
			trace.read = time.Since(started)
			m.readerWaiters.Add(-1)
		}()
	}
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
	if m.control != nil {
		m.control.begin()
	}
	m.acquirePressure(p, w)
	m.enter()
	return trace
}

func (m *queueMutex) lockPhysicalFor(turn uint64) {
	m.physicalWriter.Store(turn)
	m.mu.Lock()
	m.physicalWriter.Store(0)
}

// Drop the physical lock, keeping the writer turn and its control-service
// accounting. No later writer can invalidate the prepared row batch. A
// reader of mutable state must wait while the transaction journal is live.
func (m *queueMutex) commitOutsideLock(speculative, preparing bool, work func() error) error {
	if speculative {
		m.committing = make(chan struct{})
	}
	var released time.Time
	if m.traceTurns {
		released = time.Now()
		m.turn.physicalHold += released.Sub(m.turn.locked)
	}
	m.leave()
	m.mu.Unlock()
	defer func() {
		var relocking time.Time
		if m.traceTurns {
			relocking = time.Now()
			m.lockPhysicalFor(m.turn.id)
			m.turn.locked = time.Now()
			m.turn.physicalWait += m.turn.locked.Sub(relocking)
			if preparing {
				m.turn.prepare += relocking.Sub(released)
			} else {
				m.turn.write += relocking.Sub(released)
			}
		} else {
			m.mu.Lock()
		}
		if m.committing != nil {
			close(m.committing)
			m.committing = nil
		}
		m.enter()
	}()
	return work()
}

func (m *queueMutex) RUnlock() {
	writer := m.physicalWriter.Load()
	m.releases.Add(1)
	m.leave()
	if p := m.pressure.Load(); p != nil {
		p.release()
	}
	if m.control != nil {
		m.control.end(m.mu.RUnlock)
	} else {
		m.mu.RUnlock()
	}
	if writer != 0 {
		pc, _, _, _ := runtime.Caller(1)
		logQueueReaderRelease(writer, pc)
	}
}

func (m *queueMutex) TryLock() bool {
	id := m.writers.tryAcquire(m.mu.TryLock)
	if id == 0 {
		return false
	}
	if m.traceTurns {
		now := time.Now()
		pc, _, _, _ := runtime.Caller(1)
		m.turn = queueTurnHold{id: id, pc: pc, started: now, locked: now}
	}
	if m.control != nil {
		m.control.begin()
	}
	m.acquirePressure(m.pressure.Load(), nil)
	m.enter()
	return true
}

type queueWriterClass uint8

const (
	writerControl queueWriterClass = iota
	writerSubmission
	writerCheckin
	queueWriterClasses
)

// Writers take turns FIFO within each class. A group of already waiting
// check-ins runs before the next ordinary writer. Once that group starts,
// newly arriving check-ins wait for the next group if ordinary work is queued.
// Ordinary turns keep alternating between control and submission when both
// are waiting, preserving submission progress during continuous worker traffic.
// Readers retain RWMutex's writer exclusion and concurrent-read behavior.
type queueWriters struct {
	mu              sync.Mutex
	active          bool
	class           queueWriterClass
	lastOrdinary    queueWriterClass
	checkinsThrough *queueWriter // Last waiter in the current check-in group.
	turn            uint64
	owner           atomic.Uint64 // High bits: most recent grant; low bit: active.
	head, tail      [queueWriterClasses]*queueWriter
}

type queueWriter struct {
	ready    chan struct{}
	turn     uint64
	granted  time.Time
	measured bool
	next     *queueWriter
}

func (w *queueWriters) acquire(class queueWriterClass, started time.Time) (turn, first uint64, granted time.Time) {
	w.mu.Lock()
	if !w.active {
		turn = w.grant(class)
		if !started.IsZero() {
			granted = time.Now()
		}
		w.mu.Unlock()
		return turn, 0, granted
	}
	first = w.turn
	waiter := &queueWriter{ready: make(chan struct{}), measured: !started.IsZero()}
	if w.tail[class] == nil {
		w.head[class] = waiter
	} else {
		w.tail[class].next = waiter
	}
	w.tail[class] = waiter
	w.mu.Unlock()
	<-waiter.ready
	return waiter.turn, first, waiter.granted
}

func (w *queueWriters) tryAcquire(tryPhysical func() bool) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active || !tryPhysical() {
		return 0
	}
	return w.grant(writerControl)
}

// Called with w.mu. Grant order is the join order for diagnostic owners.
func (w *queueWriters) grant(class queueWriterClass) uint64 {
	w.active, w.class = true, class
	if class != writerCheckin {
		w.lastOrdinary = class
	}
	w.turn++
	w.owner.Store(w.turn<<1 | 1)
	return w.turn
}

func (w *queueWriters) release() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	class := writerSubmission - w.lastOrdinary
	if w.head[class] == nil {
		class = writerSubmission - class
	}
	if w.head[writerCheckin] != nil {
		if w.checkinsThrough == nil && (w.class != writerCheckin || w.head[class] == nil) {
			w.checkinsThrough = w.tail[writerCheckin]
		}
		if w.checkinsThrough != nil {
			class = writerCheckin
		}
	}
	if next := w.head[class]; next != nil {
		w.head[class] = next.next
		if next.next == nil {
			w.tail[class] = nil
		}
		if next == w.checkinsThrough {
			w.checkinsThrough = nil
		}
		next.turn = w.grant(class)
		if next.measured {
			next.granted = time.Now()
		}
		close(next.ready)
		return true
	}
	w.active = false
	w.owner.Store(w.turn << 1)
	return false
}

type classifiedQueueMutex struct {
	*queueMutex
	class queueWriterClass
}

func (m classifiedQueueMutex) Lock() {
	pc, _, _, _ := runtime.Caller(1)
	m.queueMutex.lock(m.class, pc)
}

func (m *queueMutex) lockTraced(pc uintptr) queueTurnWait { return m.lock(writerControl, pc) }
func (m classifiedQueueMutex) lockTraced(pc uintptr) queueTurnWait {
	return m.queueMutex.lock(m.class, pc)
}

type writerTurnClassKey struct{}

func (m *queueMutex) TryRLock() bool {
	if !m.mu.TryRLock() {
		return false
	}
	if m.committing != nil {
		m.mu.RUnlock()
		return false
	}
	if m.control != nil {
		m.control.begin()
	}
	m.acquirePressure(m.pressure.Load(), nil)
	m.enter()
	return true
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

func (m *queueMutex) acquirePressure(p *queuePressure, w *queuePressureWait) {
	if p == nil {
		p = m.pressure.Load()
	}
	if p != nil {
		p.acquired(w)
	}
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
