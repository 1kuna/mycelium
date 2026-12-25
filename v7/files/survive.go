package files

import (
	"context"
	"errors"
	"log"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

// naming is what the queue says about its files while it holds its own lock,
// so saying it waits for nothing. hear takes it in.
type naming struct {
	mu     sync.Mutex
	files  []contract.OwnedFile
	policy *contract.Policy
}

// Named hears whose files are, from the decision that named them.
func (s *Store) Named(files []contract.OwnedFile) {
	select {
	case <-s.index.lent:
	default:
		return // nobody keeps copies; the queue's index is read when someone does
	}
	n := &s.index.naming
	n.mu.Lock()
	n.files = append(n.files, files...)
	n.mu.Unlock()
	s.index.nudge()
}

// UsePolicy hears where owners let their files be stored.
func (s *Store) UsePolicy(p contract.Policy) {
	n := &s.index.naming
	n.mu.Lock()
	n.policy = &p
	n.mu.Unlock()
	s.index.nudge()
}

// hear takes in what the queue said. The caller holds x.mu.
func (x *index) hear() {
	x.naming.mu.Lock()
	files, policy := x.naming.files, x.naming.policy
	x.naming.files, x.naming.policy = nil, nil
	x.naming.mu.Unlock()
	for _, f := range files {
		x.addOwners(f.SHA256, f.For)
	}
	if policy == nil {
		return
	}
	before := x.policy
	x.policy = policy
	if before != nil && maps.EqualFunc(before.StoredOn, policy.StoredOn, slices.Equal[[]string]) {
		return
	}
	for sha := range x.refs {
		x.touch(sha)
	}
	for _, h := range x.machines {
		for sha := range h.kept {
			x.touch(sha)
		}
	}
}

// addOwners adds owners of one file.
func (x *index) addOwners(sha string, owners map[string]int) {
	was := x.owners[sha]
	all := was
	for owner := range owners {
		if _, ok := was[owner]; !ok {
			if all = maps.Clone(owners); was != nil {
				maps.Copy(all, was)
			}
			break
		}
	}
	if len(all) == len(was) {
		return
	}
	if x.owners == nil {
		x.owners = map[string]map[string]int{}
	}
	x.owners[sha] = all
	if _, young := x.fresh[sha]; !young { // that one is decided once its producer has reported it
		x.touch(sha)
	}
}

// RequireSecondCopies has Protect wait. The queue's records then survive this
// machine, so the files they name should too.
func (s *Store) RequireSecondCopies() { s.surviving.Store(true) }

const (
	protectWait  = 20 * time.Second // then the caller sends its request again
	protectPoll  = 50 * time.Millisecond
	errandWait   = 15 * time.Minute // for one small file, however it is getting its copy
	errandRate   = 10 << 20         // bytes a second a large one may take beyond that
	errandGap    = time.Minute      // without anyone asking, after which the next wait is a new one
	errandTries  = 4                // failures on the share before a decision goes ahead
	shareStalled = 30 * time.Second // without one byte moved for a file, or while the share takes none at all
	shareHeard   = 2 * time.Minute  // how long a refusal says something about the share
)

// Protect returns once each file would outlive the queue's machine: another
// machine that shares nothing with it keeps the file, or the NAS has it. A
// file nothing can take right now doesn't hold the queue up; it gets its copy
// later, and health counts it meanwhile.
func (s *Store) Protect(ctx context.Context, files []contract.OwnedFile) error {
	if !s.surviving.Load() {
		return nil
	}
	s.Named(files)
	stored := make([]storedFile, len(files))
	for i, f := range files {
		stored[i] = blobFile(f.FileRef)
	}
	return s.awaitCopies(ctx, stored)
}

// ProtectProjectWheels is Protect for a project's wheels, which only the NAS
// keeps a second copy of.
func (s *Store) ProtectProjectWheels(ctx context.Context, project string, wheels []contract.FileRef) error {
	if !s.surviving.Load() || s.cold == nil {
		return nil
	}
	stored := make([]storedFile, len(wheels))
	for i, w := range wheels {
		stored[i] = wheelFile(filepath.Join(wheelsFolder, wheelScope(project), w.SHA256), w.SizeBytes)
	}
	return s.awaitCopies(ctx, stored)
}

func (s *Store) awaitCopies(ctx context.Context, files []storedFile) error {
	over := time.NewTimer(protectWait)
	defer over.Stop()
	for {
		start := time.Now()
		if files = s.awaited(files); len(files) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-over.C:
			return &contract.APIError{Status: http.StatusServiceUnavailable, Code: contract.CodeFileCopyPending, RetryAfter: time.Second,
				Message: "named files are still being copied to a second machine; send this again"}
		case <-time.After(max(protectPoll, 10*time.Since(start))): // looking at thousands of files takes a while
		}
	}
}

// awaited returns the files a decision still waits for.
func (s *Store) awaited(files []storedFile) (waits []storedFile) {
	now := s.index.now()
	if s.cold != nil {
		now = s.cold.clock.Now()
	}
	for part := range slices.Chunk(files, 256) {
		kept := s.index.standings(part)
		var shared []fileCopies
		if s.cold != nil {
			shared = s.cold.copies.look(part)
		}
		waits = append(waits, s.errands.look(part, kept, shared, now)...)
	}
	return waits
}

// standing is where a file is with its second copy.
type standing int

const (
	alone  standing = iota // and nothing can take it now
	coming                 // it can be copied, or is being copied
	safely                 // it has its copies
)

// standings says where files are with the other machines.
func (x *index) standings(files []storedFile) []standing {
	out := make([]standing, len(files))
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.active() {
		return out
	}
	x.look(x.now())
	x.hear()
	for i, file := range files {
		if file.wheel != "" {
			continue
		}
		hs := x.holdersOf(file.SHA256, file.SizeBytes, true, false)
		switch {
		case safe(hs):
			out[i] = safely
		case slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Present && h.Keeping && !h.Barred }),
			PlaceCopies(uint64(file.SizeBytes), false, hs).Keep != "":
			out[i] = coming
		}
	}
	return out
}

// look returns what is known of files here and on the share.
func (l *copyList) look(files []storedFile) []fileCopies {
	out := make([]fileCopies, len(files))
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, file := range files {
		f := l.files[file.key()]
		if f == nil { // the first scan hasn't come to it
			f = l.entry(file)
			f.hot = true
		}
		out[i] = *f
	}
	return out
}

// errand is one file that decisions wait for. They ask nothing else about how
// it is getting on, so what happens to another file never ends or prolongs
// their wait. Its copy goes to the share ahead of everything else, at full
// speed and beside the driver, which may be reading a folder or a large file
// for minutes.
type errand struct {
	file        storedFile
	since, last time.Time // when a decision first asked, and last

	// On the share: one step copies the file or reads its copy back.
	step  step
	moved atomic.Int64 // during a step: when a byte last went to the share or came back
	fails int
	again time.Time // the next step may begin
}

type step int

const (
	idle step = iota
	lined
	moving
)

func (e *errand) stalled(now time.Time) bool {
	return e.step == moving && now.Sub(time.Unix(0, e.moved.Load())) >= shareStalled
}

const errandRunners = 4

// errands are the files decisions wait for. mu is never held across I/O, and
// is taken after a copyList's.
type errands struct {
	mu    sync.Mutex
	files map[string]*errand
	line  []*errand
	wake  chan struct{}
	swept time.Time

	// While the share takes no file at all: since when, and the last sign of it.
	away, refused time.Time
}

// look returns which of files are still worth waiting for, and lines up those
// the share needs. shared is empty without a share.
func (r *errands) look(files []storedFile, kept []standing, shared []fileCopies, now time.Time) (waits []storedFile) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.Sub(r.swept) > errandGap {
		maps.DeleteFunc(r.files, func(_ string, e *errand) bool { return e.step == idle && now.Sub(e.last) > errandGap })
		r.swept = now
	}
	stuck := 0
	for _, e := range r.files {
		if e.stalled(now) {
			stuck++
		}
	}
	takes := !r.gone(now) && stuck < errandRunners
	for i, file := range files {
		if kept[i] == safely || shared != nil && shared[i].coldGood() {
			continue
		}
		e := r.files[file.key()]
		if e == nil {
			e = &errand{file: file}
			r.files[file.key()] = e
		}
		if now.Sub(e.last) > errandGap {
			e.since, e.fails, e.again = now, 0, now
		}
		e.last = now
		at := kept[i]
		if shared != nil && shared[i].hotGood() && r.share(e, now) && (takes || e.step == moving) {
			at = coming
		}
		if at == coming && now.Sub(e.since) < errandWait+time.Duration(file.SizeBytes/errandRate)*time.Second {
			waits = append(waits, file)
		}
	}
	return waits
}

// share lines e up for its next step and reports whether its copy can still
// be expected.
func (r *errands) share(e *errand, now time.Time) bool {
	if e.fails >= errandTries {
		return false
	}
	if e.step == idle && !now.Before(e.again) {
		e.step = lined
		r.line = append(r.line, e)
		r.signal()
	}
	return !e.stalled(now)
}

// gone reports a share that has refused everything for a while.
func (r *errands) gone(now time.Time) bool {
	return !r.away.IsZero() && now.Sub(r.refused) <= shareHeard && now.Sub(r.away) >= shareStalled
}

// heard notes whether the share takes files.
func (r *errands) heard(takes bool, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case takes:
		r.away = time.Time{}
	case r.away.IsZero() || now.Sub(r.refused) > shareHeard:
		r.away = now
	}
	r.refused = now
}

func (r *errands) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// has reports whether a step of file is waiting or under way.
func (r *errands) has(file storedFile) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.files[file.key()]
	return e != nil && e.step != idle
}

// begin takes the next errand in line, or returns nil.
func (r *errands) begin(now time.Time) *errand {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.line) == 0 {
		return nil
	}
	e := r.line[0]
	r.line = r.line[1:]
	if len(r.line) > 0 {
		r.signal()
	}
	e.step = moving
	e.moved.Store(now.UnixNano())
	return e
}

// end notes how a step went. Whoever still waits lines the next one up.
func (r *errands) end(e *errand, err error, refused bool, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.step = idle
	var full *nasFloorError
	switch {
	case err == nil:
	case refused:
		e.again = now.Add(time.Second)
	case errors.As(err, &full): // for this file; a smaller one may fit
		e.fails = errandTries
	default:
		e.again = now.Add(time.Duration(e.fails) * 2 * time.Second) // the first time at once
		e.fails++
	}
}

func (c *ColdTier) runErrands(ctx context.Context, paused func() bool) {
	r := &c.hot.errands
	for {
		e := r.begin(c.clock.Now())
		if e == nil {
			select {
			case <-ctx.Done():
				return
			case <-r.wake:
			}
			continue
		}
		refused, err := c.saveNow(ctx, e, paused)
		if ctx.Err() != nil {
			return
		}
		r.heard(!refused, c.clock.Now())
		var source sourceError
		if errors.As(err, &source) {
			c.copies.change(e.file.key(), func(f *fileCopies) { f.bad = true })
		}
		r.end(e, err, refused, c.clock.Now())
		if err != nil {
			log.Printf("queue: could not copy %s to the share at once: %v", e.file.key(), err)
		}
	}
}

// saveNow takes one step for e. refused says that the share takes no file.
func (c *ColdTier) saveNow(ctx context.Context, e *errand, paused func() bool) (refused bool, err error) {
	if paused() {
		return true, errColdPaused
	}
	root, err := c.openShare()
	if err != nil {
		return true, err
	}
	defer root.Close()
	at := speed{moved: &e.moved}
	if cold, ok := c.copies.cold(e.file.key()); !ok {
		_, err = c.saveOne(ctx, root, e.file, paused, at)
	} else if !cold.checked {
		t := newTurn(ctx, c.clock, nil, at)
		defer t.end()
		_, err = c.readCopy(ctx, root, e.file, t)
	}
	return c.ends(ctx, root, err), err
}

// CopiesHealth counts the files by their copies where there is no NAS.
func (s *Store) CopiesHealth() contract.FileCopiesHealth {
	c := s.Holdings().Copies
	out := contract.FileCopiesHealth{State: "ready", Reason: c.Waiting,
		Counts: &contract.FileCopyCounts{Files: c.Safe + c.Under + c.None, OneCopy: c.Under, QueueDiskOnly: c.Under,
			QueueDiskOnlyBytes: c.UnderBytes, NoCopy: c.None}}
	switch {
	case !s.index.placing():
		out.State, out.Counts, out.Reason = "waiting", nil, "there is no NAS, and no other machine lends room for second copies"
	case c.Copying > 0:
		out.State = "copying"
	case c.Under > 0:
		out.State = "waiting"
	}
	return out
}

func (x *index) placing() bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.active()
}
