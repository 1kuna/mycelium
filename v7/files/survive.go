package files

import (
	"cmp"
	"context"
	"errors"
	"log"
	"maps"
	"net/http"
	"os"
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
	forgets      = 15 * time.Minute // without another failure, after which the next is a new trouble
	takesAtLeast = 15 * time.Minute // for one small file
	takesPer     = 10 << 20         // bytes a second a large one may take beyond that
	largeFile    = 1 << 30          // a larger one leaves room for others beside it
)

// takesFor is how long one file's copy may take.
func takesFor(size int64, least time.Duration) time.Duration {
	return least + time.Duration(size/takesPer)*time.Second
}

// trouble is how badly something goes: the NAS, a machine, one file at either,
// or the queue's own copy of a file. Each failure adds to it, and only getting
// something done ends it.
type trouble struct {
	since, last time.Time // of the failures since it last went right
	right       time.Time // when that was
	retry       time.Time // not tried again before
	file        string    // whose the first failure was
	many        bool      // and others failed too, so it isn't the file
}

// fail adds a failure of file, or of whatever was tried if file is empty. began
// is when it was tried, if it never finished. The next try comes after as long
// as it has failed so far, and at most after most.
func (t *trouble) fail(file string, began, now time.Time, most time.Duration) {
	if t.since.IsZero() || now.Sub(t.last) > forgets {
		*t = trouble{since: now, right: t.right, file: file}
	}
	if !began.IsZero() && began.Before(t.since) {
		t.since = later(began, t.right)
	}
	t.last, t.many = now, t.many || file == "" || file != t.file
	t.retry = now.Add(min(max(t.last.Sub(t.since), time.Second), most))
}

func (t *trouble) well(now time.Time) { *t = trouble{right: now} }

// lasts reports more than one bad moment.
func (t *trouble) lasts() bool { return t.last.Sub(t.since) >= refusesFor }

// down reports that it can't be done now.
func (t *trouble) down(now time.Time) bool { return t.lasts() && now.Before(t.retry) }

// takesNone is down for a place, which one file alone doesn't prove.
func (t *trouble) takesNone(now time.Time) bool { return t.many && t.down(now) }

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Protect returns once each file would outlive the queue's machine: another
// machine that shares nothing with it keeps the file, or the NAS has it.
//
// One copy is enough only while no second place can take the file: there is
// none, it has no room, it kept failing, or nothing got done there for as long
// as the file may take. A place not heard from yet, one failure or a place in
// line show nothing, and the decision waits. A file let through gets its copy
// later, and health counts it meanwhile. A file with no good copy at all is
// asked for again.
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
	now, r := s.index.now(), s.errands
	var all int64
	for _, file := range files {
		all += file.SizeBytes
	}
	for part := range slices.Chunk(files, 256) {
		r.ask(part, all, now)
		kept, moved := s.index.standings(part)
		var shared []fileCopies
		if s.cold != nil {
			shared = s.cold.copies.look(part)
		}
		for i, v := range r.look(part, kept, shared, moved, now) {
			file := part[i]
			// The queue's own copy would be the only one. Reading a few is
			// cheap, and a bad one can be why nobody could fetch it.
			if v == goesOn && (kept[i] == refusing || kept[i] == alone && all <= largeFile) && (shared == nil || !shared[i].coldGood()) {
				v = s.sound(file)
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

// damage is what reading the queue's own copy of a file came to.
type damage struct {
	trouble
	of    storedFile
	wrong bool // the bytes are another file's
}

func (d damage) bad() bool { return d.wrong || d.lasts() }

// bad reports that the queue's own copy of a file doesn't count: its bytes are
// wrong, or can't be read.
func (s *Store) bad(key string) bool {
	d, ok := s.damaged.Load(key)
	return ok && d.(damage).bad()
}

// spoiled lists the copies that don't count.
func (s *Store) spoiled() (out []damage) {
	for _, d := range s.damaged.Range {
		if d := d.(damage); d.bad() {
			out = append(out, d)
		}
	}
	return out
}

// sound reads the queue's own copy of file. Nothing else decides whether it is
// good, so a late report about bytes replaced since does no harm. A bad copy
// stops counting at once, and the next upload replaces it.
func (s *Store) sound(file storedFile) verdict {
	key, path := file.key(), filepath.Join(s.root, file.path())
	info, err := os.Lstat(path)
	if missing(err) {
		return gone
	}
	if err == nil {
		err = verifyPart(path, file.FileRef)
	}
	lock := s.placement(file.SHA256)
	lock.Lock()
	defer lock.Unlock()
	if now, statErr := os.Lstat(path); info != nil && (statErr != nil || !os.SameFile(info, now)) {
		return comes // replaced meanwhile
	}
	was, known := s.damaged.Load(key)
	if err == nil {
		if known {
			s.damaged.Delete(key)
			s.counts(file)
		}
		return goesOn
	}
	d := damage{of: file, wrong: errors.Is(err, ErrIntegrity)}
	if known {
		d.trouble = was.(damage).trouble
	}
	d.fail(key, time.Time{}, s.index.now(), errandGap)
	s.damaged.Store(key, d)
	if !d.bad() {
		return comes
	}
	if !known || !was.(damage).bad() {
		log.Printf("queue: the stored copy of %s is damaged, so it's replaced when it is uploaded again: %v", key, err)
	}
	if s.cold != nil {
		s.cold.copies.hotGone(key)
	}
	if file.wheel == "" {
		s.index.removed(file.SHA256, false)
	}
	return gone
}

// lookAgain reads the copies that couldn't be read, either those in doubt or
// those that don't count any more: the disk may have come round.
func (s *Store) lookAgain(bad bool) {
	for _, d := range s.damaged.Range {
		if d := d.(damage); !d.wrong && d.bad() == bad {
			s.sound(d.of)
		}
	}
}

// counts has the queue's own copy of file count.
func (s *Store) counts(file storedFile) {
	s.errands.renew(file.key())
	if file.wheel == "" {
		s.index.landed(file.FileRef)
	}
	if s.cold != nil {
		s.cold.copies.landed(file)
	}
}

// lost reports that the queue's copy of a blob is bad and no other is known.
func (s *Store) lost(sha string) bool {
	if !s.bad(sha) || s.index.kept(sha) {
		return false
	}
	if s.cold == nil {
		return true
	}
	l := &s.cold.copies
	l.mu.Lock()
	defer l.mu.Unlock()
	f := l.files[sha]
	return l.scanned && (f == nil || f.cold == nil)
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

// standings says where files are with the other machines, and when one of those
// last got a copy done.
func (x *index) standings(files []storedFile) ([]standing, time.Time) {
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
	return out, x.moved
}

func (x *index) standing(ref contract.FileRef) standing {
	now, failed := x.now(), false
	hs := x.holdersOf(ref.SHA256, ref.SizeBytes, true, false)
	if safe(hs) {
		return safely
	}
	for i, h := range hs {
		if m := x.machines[h.Machine]; m != nil { // one that failed a moment ago is asked again
			f := m.failed[ref.SHA256]
			if hs[i].Failing = m.trouble.takesNone(now) || f != nil && f.down(now); hs[i].Failing {
				hs[i].Keeping, failed = false, true
			}
		}
	}
	has := slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Machine != storeName && h.counts() })
	switch {
	case slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Present && h.Keeping && !h.Barred }),
		PlaceCopies(uint64(ref.SizeBytes), false, hs).Keep != "":
		return coming
	case x.comesBack(ref.SHA256, hs):
		if x.fetchBack(ref.SHA256); !x.back[ref.SHA256].down(now) {
			return coming
		}
		return elsewhere
	case has:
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

// errand is one file that decisions wait for. Its copy goes to the share ahead
// of everything else, at full speed and beside the driver, which may be reading
// a folder or a large file for minutes.
type errand struct {
	file        storedFile
	since, last time.Time // when a decision first asked, and last
	all         int64     // the bytes the smallest decision waits for

	// On the share: one step copies the file or reads its copy back.
	step  step
	began time.Time
	moved atomic.Int64 // during a step: when a byte last went to the share or came back
	there trouble
}

type step int

const (
	idle step = iota
	lined
	moving
)

// stuck reports a step that stands still or has taken far too long.
func (e *errand) stuck(now time.Time) bool {
	return e.step == moving && (now.Sub(time.Unix(0, e.moved.Load())) >= refusesFor || now.Sub(e.began) >= takesFor(e.file.SizeBytes, takesAtLeast))
}

// before orders the files that wait. The decision with the least to copy goes
// first, so a small result doesn't wait behind a huge submission. Every fourth
// turn goes to the file that has waited longest, so that one gets its turn too.
func (e *errand) before(o *errand, turn int) int {
	if turn%4 == 0 {
		return e.since.Compare(o.since)
	}
	return cmp.Or(cmp.Compare(e.all, o.all), cmp.Compare(e.file.SizeBytes, o.file.SizeBytes), e.since.Compare(o.since))
}

const errandRunners = 4

// errands are the files decisions wait for, and how the NAS does. mu is never
// held across I/O, and is taken after an index's or a copyList's.
type errands struct {
	mu     sync.Mutex
	files  map[string]*errand
	line   []*errand
	moving []*errand
	turn   int
	wake   chan struct{}
	swept  time.Time

	nas     trouble
	full    int64 // the smallest file it had no room for
	fullAt  time.Time
	oneCopy time.Time // when a place that didn't get it done last let a decision through
}

// ask notes that a decision waits for files, which are part of all bytes.
func (r *errands) ask(files []storedFile, all int64, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.Sub(r.swept) > errandGap {
		maps.DeleteFunc(r.files, func(_ string, e *errand) bool { return e.step == idle && now.Sub(e.last) > errandGap })
		r.swept = now
	}
	for _, file := range files {
		e := r.files[file.key()]
		if e == nil || e.step == idle && now.Sub(e.last) > errandGap {
			e = &errand{file: file, since: now, all: all}
			r.files[file.key()] = e
		}
		e.last, e.all = now, min(e.all, all)
	}
}

// look says what a decision does about each file, and lines up those the share
// needs. shared is empty without a share. moved is when another machine last got
// a copy done.
func (r *errands) look(files []storedFile, kept []standing, shared []fileCopies, moved, now time.Time) []verdict {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]verdict, len(files))
	for i, file := range files {
		e := r.files[file.key()]
		if kept[i] == safely || shared != nil && shared[i].coldGood() {
			if e != nil && e.step == idle {
				delete(r.files, file.key())
			}
			continue
		}
		if e == nil { // another decision just saw it done
			out[i] = comes
			continue
		}
		most := takesFor(file.SizeBytes, takesAtLeast)
		if kept[i] == coming && now.Sub(later(e.since, moved)) < most {
			out[i] = comes
		}
		if shared != nil {
			if f := shared[i]; !f.hot && f.cold == nil {
				if kept[i] == alone || kept[i] == refusing {
					out[i] = gone
				}
				continue
			}
			takes, room := r.takes(now), !r.hasNoRoom(file.SizeBytes, now)
			if room && e.step == idle && !now.Before(e.there.retry) && (takes || len(r.line) < errandRunners) {
				e.step = lined
				r.line = append(r.line, e)
			}
			if takes && room && !e.there.down(now) && !e.stuck(now) && now.Sub(later(e.since, r.nas.right)) < most {
				out[i] = comes
			}
		}
		if out[i] == goesOn && (shared != nil || kept[i] == coming || kept[i] == refusing) {
			r.oneCopy = now
		}
	}
	r.signal()
	return out
}

// renew forgets what came of a file's bytes before they were stored again.
func (r *errands) renew(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.files[key]; e != nil {
		e.there = trouble{}
	}
}

// takes reports whether the NAS takes files. The caller holds r.mu.
func (r *errands) takes(now time.Time) bool {
	stuck := 0
	for _, e := range r.moving {
		if e.stuck(now) {
			stuck++
		}
	}
	return stuck < errandRunners && !r.nas.takesNone(now)
}

func (r *errands) hasNoRoom(size int64, now time.Time) bool {
	return !r.fullAt.IsZero() && size >= r.full && now.Sub(r.fullAt) < errandGap
}

// failedAt is when the NAS last didn't answer, as far as is known.
func (r *errands) failedAt(now time.Time) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.takes(now) {
		return now
	}
	return r.nas.last
}

// passing says that decisions go ahead with one copy because no other place got
// theirs done.
func (r *errands) passing(now time.Time) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.oneCopy.IsZero() || now.Sub(r.oneCopy) > forgets {
		return ""
	}
	return "some decisions went ahead with one copy of a file, because no other place took it in time"
}

// inOrder sorts files that wait for a machine: those a decision waits for
// first.
func (r *errands) inOrder(files []string, turn int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	slices.SortFunc(files, func(a, b string) int {
		switch x, y := r.files[a], r.files[b]; {
		case x != nil && y != nil:
			return cmp.Or(x.before(y, turn), cmp.Compare(a, b))
		case x != nil:
			return -1
		case y != nil:
			return 1
		}
		return cmp.Compare(a, b)
	})
}

// wanted reports whether a decision waits for a blob.
func (r *errands) wanted(sha string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.files[sha]
	return e != nil && now.Sub(e.last) <= errandGap
}

// signal wakes a runner if there is work. The caller holds r.mu.
func (r *errands) signal() {
	if len(r.line) == 0 {
		return
	}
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

// begin takes the next errand in line, or returns nil. Large files leave half
// the runners to others.
func (r *errands) begin(now time.Time) *errand {
	r.mu.Lock()
	defer r.mu.Unlock()
	large := 0
	for _, e := range r.moving {
		if e.file.SizeBytes > largeFile && !e.stuck(now) {
			large++
		}
	}
	r.line = slices.DeleteFunc(r.line, func(e *errand) bool {
		if now.Sub(e.last) <= errandGap {
			return false
		}
		e.step = idle // nobody waits for it any more
		return true
	})
	next := -1
	for i, e := range r.line {
		if (large < errandRunners/2 || e.file.SizeBytes <= largeFile) && (next < 0 || e.before(r.line[next], r.turn) < 0) {
			next = i
		}
	}
	if next < 0 {
		return nil
	}
	e := r.line[next]
	r.line = slices.Delete(r.line, next, next+1)
	r.turn++
	r.signal()
	e.step, e.began = moving, now
	e.moved.Store(now.UnixNano())
	r.moving = append(r.moving, e)
	return e
}

// end notes how a step went. Whoever still waits lines the next one up. tried
// is false if the share was gone before the step came to the file.
func (r *errands) end(e *errand, err error, tried bool, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.step = idle
	r.moving = slices.DeleteFunc(r.moving, func(o *errand) bool { return o == e })
	var full *nasFloorError
	switch {
	case err == nil:
		e.there = trouble{}
	case !tried, errors.As(err, &full):
		e.there.retry = now.Add(time.Second)
	default:
		e.there.fail(e.file.key(), time.Time{}, now, errandGap)
	}
	r.signal()
}

func (c *ColdTier) runErrands(ctx context.Context, paused func() bool) {
	r := c.hot.errands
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
		tried, away, err := c.saveNow(ctx, e, paused)
		if ctx.Err() != nil {
			return
		}
		c.heard(e.file, away, err)
		r.end(e, err, tried, c.clock.Now())
		if err != nil {
			log.Printf("queue: could not copy %s to the share at once: %v", e.file.key(), err)
		}
	}
}

// heard notes what came of using the share for file. away says that it failed
// for all. Only a good copy shows that it takes files.
func (c *ColdTier) heard(file storedFile, away bool, err error) {
	now, r, good := c.clock.Now(), c.hot.errands, err == nil && c.copies.get(file.key()).coldGood()
	var full *nasFloorError
	var source sourceError
	if errors.As(err, &source) {
		c.hot.sound(file)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case good:
		r.nas.well(now)
	case errors.As(err, &full):
		if !r.hasNoRoom(file.SizeBytes, now) {
			r.full = file.SizeBytes
		}
		r.fullAt = now
	case away:
		r.nas.fail("", time.Time{}, now, errandGap)
	case err != nil:
		r.nas.fail(file.key(), time.Time{}, now, errandGap)
	}
}

var errNotCopied = errors.New("the file changed or is being removed")

// saveNow takes one step for e, unless the share is away before it has tried.
func (c *ColdTier) saveNow(ctx context.Context, e *errand, paused func() bool) (tried, away bool, err error) {
	if paused() {
		return false, true, errColdPaused
	}
	root, err := c.openShare()
	if err != nil {
		return false, true, err
	}
	defer root.Close()
	at := speed{moved: &e.moved}
	if cold, ok := c.copies.cold(e.file.key()); !ok {
		if _, err = c.saveOne(ctx, root, e.file, paused, at); err == nil {
			if f := c.copies.get(e.file.key()); f.hot && f.cold == nil {
				err = sourceError{errNotCopied}
			}
		}
	} else if !cold.checked {
		t := newTurn(ctx, c.clock, nil, at)
		defer t.end()
		_, err = c.readCopy(ctx, root, e.file, t)
	}
	return true, c.ends(ctx, root, err), err
}

// CopiesHealth counts the files by their copies where there is no NAS.
func (s *Store) CopiesHealth() contract.FileCopiesHealth {
	c := s.Holdings().Copies
	out := contract.FileCopiesHealth{State: "ready", Reason: cmp.Or(s.errands.passing(s.index.now()), c.Waiting),
		Counts: &contract.FileCopyCounts{Files: c.Safe + c.Under + c.None, OneCopy: c.Under, QueueDiskOnly: c.Under,
			QueueDiskOnlyBytes: c.UnderBytes, NoCopy: c.None, Unreadable: len(s.spoiled())}}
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
