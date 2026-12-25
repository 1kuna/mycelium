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
	errandGap    = time.Minute      // without anyone asking, after which a file's errand is forgotten
	refusesFor   = 30 * time.Second // of failing, or of moving no byte: then a place can't take a file now
	takesAtLeast = 15 * time.Minute // for one small file, once its own copy has begun
	takesPer     = 10 << 20         // bytes a second a large one may take beyond that
	shareHeard   = 2 * time.Minute  // how long a refusal says something about the share
)

// takesFor is how long one file's own copy may take. Waiting in line doesn't
// count.
func takesFor(size int64) time.Duration {
	return takesAtLeast + time.Duration(size/takesPer)*time.Second
}

// trouble is what a place failed at, from the first time to the last.
type trouble struct{ since, last time.Time }

func (t *trouble) add(now time.Time) {
	if t.since.IsZero() {
		t.since = now
	}
	t.last = now
}

// lasts reports more than one bad moment: the place can't do it now.
func (t trouble) lasts() bool { return t.last.Sub(t.since) >= refusesFor }

// next is when to try again: after as long as it has failed so far.
func (t trouble) next(least, most time.Duration) time.Time {
	return t.last.Add(min(max(t.last.Sub(t.since), least), most))
}

// Protect returns once each file would outlive the queue's machine: another
// machine that shares nothing with it keeps the file, or the NAS has it.
//
// One copy is enough only while no second place can take the file, and that
// has to be shown: there is no such place, it has no room, or it kept failing
// or stood still for a while. A place not heard from yet, one failure or a
// place in line show nothing, and the decision waits. A file let through gets
// its copy later, and health counts it meanwhile. A file with no good copy at
// all is asked for again.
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
		waits, lost := s.awaited(files)
		if len(lost) != 0 {
			return damagedFile()
		}
		if files = waits; len(files) == 0 {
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

func damagedFile() error {
	return &contract.APIError{Status: http.StatusServiceUnavailable, Code: contract.CodeFileStoreBusy, RetryAfter: time.Second,
		Message: "the only copy of a named file can't be read or is damaged; upload it again and retry"}
}

// awaited returns the files a decision still waits for, and those with no good
// copy left.
func (s *Store) awaited(files []storedFile) (waits, lost []storedFile) {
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
		for i, v := range s.errands.look(part, kept, shared, now) {
			file := part[i]
			if v == goesOn && (kept[i] == alone || kept[i] == refusing) && (shared == nil || !shared[i].coldGood()) {
				_, bad := s.damaged.Load(file.key())
				if bad || kept[i] == refusing && !s.sound(file) { // which can be why nobody could fetch it
					v = gone
				}
			}
			switch v {
			case comes:
				waits = append(waits, file)
			case gone:
				lost = append(lost, file)
			}
		}
	}
	return waits, lost
}

// sound reads the store's own copy of file.
func (s *Store) sound(file storedFile) bool {
	if file.wheel != "" {
		return true
	}
	err := verifyPart(s.blobPath(file.SHA256), file.FileRef)
	if errors.Is(err, ErrIntegrity) {
		s.damage(file)
	}
	return err == nil
}

// damage stops counting the store's own copy of file. The next upload of it
// replaces those bytes.
func (s *Store) damage(file storedFile) {
	if s.cold != nil {
		s.cold.copies.change(file.key(), func(f *fileCopies) { f.bad = true })
	}
	if file.wheel != "" {
		return // sending one again reads the stored one
	}
	log.Printf("queue: the stored copy of %s is damaged; it's replaced when it is uploaded again", file.key())
	s.damaged.Store(file.SHA256, true)
	s.index.removed(file.SHA256, false)
}

// verdict is what a decision does about one file.
type verdict int

const (
	goesOn verdict = iota // it has its copies, or nothing can take one now
	comes                 // a copy comes, or may
	gone                  // no good copy is left
)

// standing is where a file is with its second copy on other machines.
type standing int

const (
	alone     standing = iota // no other machine has it or can take it
	refusing                  // the same, after those that could kept failing
	elsewhere                 // one other machine has it, and no second can take it
	coming                    // it can be copied, is being copied, or nobody knows yet
	safely                    // it has its copies
)

// standings says where files are with the other machines.
func (x *index) standings(files []storedFile) []standing {
	out := make([]standing, len(files))
	x.mu.Lock()
	defer x.mu.Unlock()
	unheard := x.unheard()
	if x.active() {
		x.look(x.now())
		x.hear()
	}
	for i, file := range files {
		if file.wheel != "" {
			continue
		}
		if x.active() {
			out[i] = x.standing(file.FileRef)
		}
		if unheard && out[i] != safely {
			out[i] = coming
		}
	}
	return out
}

func (x *index) standing(ref contract.FileRef) standing {
	hs := x.holdersOf(ref.SHA256, ref.SizeBytes, true, false)
	if safe(hs) {
		return safely
	}
	failed := false
	for i, h := range hs {
		m := x.machines[h.Machine]
		if m == nil || m.failed[ref.SHA256] == nil {
			continue
		}
		hs[i].Failing = m.failed[ref.SHA256].lasts() // a machine that failed a moment ago is asked again
		if hs[i].Failing {
			hs[i].Keeping, failed = false, true
		}
	}
	if x.stranded(ref.SHA256, hs) {
		x.fetchBack(ref.SHA256)
		if !x.back[ref.SHA256].lasts() {
			return coming
		}
		return elsewhere
	}
	switch {
	case slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Present && h.Keeping && !h.Barred }),
		PlaceCopies(uint64(ref.SizeBytes), false, hs).Keep != "":
		return coming
	case slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Machine != storeName && h.counts() }):
		return elsewhere
	case failed:
		return refusing
	}
	return alone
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
// it is getting on, so what happens to another file never ends their wait. Its
// copy goes to the share ahead of everything else, at full speed and beside the
// driver, which may be reading a folder or a large file for minutes.
type errand struct {
	file storedFile
	last time.Time // when a decision last asked

	// On the share: one step copies the file or reads its copy back.
	step  step
	began time.Time
	moved atomic.Int64 // during a step: when a byte last went to the share or came back
	here  trouble      // reading the queue's own copy
	there trouble      // everything else
	full  time.Time    // when the share had no room for it
	again time.Time    // the next step may begin
}

type step int

const (
	idle step = iota
	lined
	moving
)

// stuck reports a step that stands still or has taken far too long.
func (e *errand) stuck(now time.Time) bool {
	return e.step == moving && (now.Sub(time.Unix(0, e.moved.Load())) >= refusesFor || now.Sub(e.began) >= takesFor(e.file.SizeBytes))
}

// refused reports that the share can't take this file now.
func (e *errand) refused(now time.Time) bool {
	return e.there.lasts() || !e.full.IsZero() && now.Sub(e.full) < errandGap || e.stuck(now)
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
	share trouble // while it takes no file at all
}

// look says what a decision does about each file, and lines up those the share
// needs. shared is empty without a share.
func (r *errands) look(files []storedFile, kept []standing, shared []fileCopies, now time.Time) []verdict {
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.Sub(r.swept) > errandGap {
		maps.DeleteFunc(r.files, func(_ string, e *errand) bool { return e.step == idle && now.Sub(e.last) > errandGap })
		r.swept = now
	}
	stuck := 0
	for _, e := range r.files {
		if e.stuck(now) {
			stuck++
		}
	}
	takes := !(r.share.lasts() && now.Sub(r.share.last) <= shareHeard) && stuck < errandRunners
	out := make([]verdict, len(files))
	for i, file := range files {
		if kept[i] == safely || shared != nil && shared[i].coldGood() {
			continue
		}
		if kept[i] == coming {
			out[i] = comes
		}
		if shared == nil {
			continue
		}
		f := shared[i]
		if !f.hotGood() && f.cold == nil {
			if kept[i] == alone || kept[i] == refusing {
				out[i] = gone
			}
			continue
		}
		e := r.files[file.key()]
		if e == nil || e.step == idle && now.Sub(e.last) > errandGap {
			e = &errand{file: file}
			r.files[file.key()] = e
		}
		e.last = now
		if e.step == idle && !now.Before(e.again) {
			e.step = lined
			r.line = append(r.line, e)
			r.signal()
		}
		if takes && !e.refused(now) {
			out[i] = comes
		}
	}
	return out
}

// heard notes whether the share takes files.
func (r *errands) heard(takes bool, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if takes || now.Sub(r.share.last) > shareHeard {
		r.share = trouble{}
	}
	if !takes {
		r.share.add(now)
	}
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
	e.step, e.began = moving, now
	e.moved.Store(now.UnixNano())
	return e
}

// end notes how a step went. Whoever still waits lines the next one up. bad
// says that the queue's own copy is no good.
func (r *errands) end(e *errand, err error, refused bool, now time.Time) (bad bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.step = idle
	var full *nasFloorError
	var source sourceError
	switch {
	case err == nil:
	case refused:
		e.again = now.Add(time.Second)
	case errors.As(err, &full): // a smaller one may fit
		e.full = now
		e.again = now.Add(errandGap)
	case errors.As(err, &source):
		e.here.add(now)
		e.again = e.here.next(time.Second, errandGap)
		if bad = badSource(err) || e.here.lasts(); bad {
			delete(r.files, e.file.key()) // its next upload starts anew
		}
		return bad
	default:
		e.there.add(now)
		e.again = e.there.next(time.Second, errandGap)
	}
	return false
}

// badSource reports that the queue's own copy was read and is wrong.
func badSource(err error) bool {
	var source sourceError
	return errors.As(err, &source) && errors.Is(err, ErrIntegrity)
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
		if r.end(e, err, refused, c.clock.Now()) {
			c.hot.damage(e.file)
		}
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
