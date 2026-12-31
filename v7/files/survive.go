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

// Visits says that the queue only runs on this machine while its home can't.
// mayStay is whether a file's owners let this machine keep it. The others need
// the NAS. whose names the owners of a file or, with a WheelScope, of that
// project's wheels, as far as the queue knows any. Call it before any request.
func (s *Store) Visits(mayStay func(owners map[string]int) bool, whose func(sha, scope string) (map[string]int, error)) {
	s.mayStay, s.whose = mayStay, whose
}

// Takes reports whether a file of these owners can be kept now. It needs no
// bytes, so whoever has to wait doesn't send them again and again.
func (s *Store) Takes(owners map[string]int) error {
	if s.mayStay == nil || s.mayStay(owners) || s.cold != nil && !s.errands.nasFails(s.index.now()) {
		return nil
	}
	return staysHome()
}

func staysHome() error {
	return &contract.APIError{Status: http.StatusInsufficientStorage, Code: contract.CodeFileStaysHome,
		Message: "this work's files may only be kept at the queue's home and on its network storage, and neither can be reached now. Try again when one of them is back"}
}

const (
	protectWait  = 20 * time.Second // then the caller sends its request again
	protectPoll  = 50 * time.Millisecond
	errandGap    = time.Minute      // without anyone asking, after which nobody waits for a file any more
	refusesFor   = 30 * time.Second // of failing, or of moving no byte: then a place can't take a file now
	forgets      = 15 * time.Minute // without another failure or question, after which the next is a new one
	takesAtLeast = 15 * time.Minute // for one small file, and for a decision
	takesPer     = 10 << 20         // bytes a second either may take beyond that
	largeFile    = 1 << 30          // a larger one leaves room for others beside it
)

// takesFor is how long a copy may take, or a decision about that many bytes.
func takesFor(size int64, least time.Duration) time.Duration {
	return least + time.Duration(size/takesPer)*time.Second
}

// trouble is how badly something goes: the NAS, a machine, one file at either,
// or the queue's own copy of a file. Each failure adds to it, and getting
// something done clears it.
type trouble struct {
	since, last time.Time // of the failures
	retry       time.Time // not tried again before
	file        string    // whose the first failure was
	many        bool      // and others failed too, so it isn't the file
}

// fail adds a failure of file, or of whatever was tried if file is empty. began
// is when it was tried, if it never finished. The next try comes after as long
// as it has failed so far, and at most after most.
func (t *trouble) fail(file string, began, now time.Time, most time.Duration) {
	if t.since.IsZero() || now.Sub(t.last) > forgets {
		*t = trouble{since: now, file: file}
	}
	if !began.IsZero() && began.Before(t.since) {
		t.since = began
	}
	t.last, t.many = now, t.many || file == "" || file != t.file
	t.retry = now.Add(min(max(t.last.Sub(t.since), time.Second), most))
}

// lasts reports more than one bad moment.
func (t *trouble) lasts() bool { return t.last.Sub(t.since) >= refusesFor }

func (t *trouble) resting(now time.Time) bool { return now.Before(t.retry) }

// answer is whether a place can take a file now.
type answer int

const (
	yes  answer = iota
	soon        // it failed a moment ago, and is tried again
	no          // it has no room, may not, or kept failing
)

// answers is what a place's trouble, and its trouble with this file, come to.
// One file alone doesn't prove that a place takes none.
func answers(place, file *trouble, now time.Time) answer {
	switch {
	case place.many && place.lasts() && place.resting(now), file.lasts() && file.resting(now):
		return no
	case file.resting(now):
		return soon
	}
	return yes
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Protect returns once each file would outlive the queue's machine: another
// machine that shares nothing with it keeps the file, or the NAS has it.
//
// A decision waits while a second place may still take its files: one failure, a
// place in line or a place not heard from yet show nothing. It goes ahead with
// one copy once no place can take a file, and at the latest when its own time
// is up, which nothing extends. Health counts those, and the second copies are
// made later. A file with no good copy at all is asked for again.
func (s *Store) Protect(ctx context.Context, files []contract.OwnedFile) error {
	if !s.surviving.Load() {
		return nil
	}
	s.Named(files)
	stored, mayStay := make([]storedFile, len(files)), true
	for i, f := range files {
		stored[i] = blobFile(f.FileRef)
		mayStay = mayStay && (s.mayStay == nil || s.mayStay(f.For))
	}
	return s.awaitCopies(ctx, stored, mayStay)
}

// ProtectProjectWheels is Protect for a job's project wheels, which only the NAS
// keeps a second copy of.
func (s *Store) ProtectProjectWheels(ctx context.Context, project string, owners map[string]int, wheels []contract.FileRef) error {
	if !s.surviving.Load() || len(wheels) == 0 {
		return nil
	}
	mayStay := s.mayStay == nil || s.mayStay(owners)
	if s.cold == nil {
		if !mayStay {
			return staysHome()
		}
		return nil
	}
	stored := make([]storedFile, len(wheels))
	for i, w := range wheels {
		stored[i] = wheelFile(filepath.Join(wheelsFolder, WheelScope(project), w.SHA256), w.SizeBytes)
	}
	return s.awaitCopies(ctx, stored, mayStay)
}

// awaitCopies fails if a file that mayn't stay here has no other place.
func (s *Store) awaitCopies(ctx context.Context, files []storedFile, mayStay bool) error {
	over := time.NewTimer(protectWait)
	defer over.Stop()
	most, oneCopy := takesFor(sizeOf(files), takesAtLeast), false
	for {
		start := time.Now()
		waits, lost, one := s.awaited(files, most)
		if len(lost) != 0 {
			return damagedFile()
		} else if one && !mayStay {
			return staysHome()
		}
		oneCopy = oneCopy || one
		if files = waits; len(files) == 0 {
			if oneCopy {
				s.errands.wentAhead(s.index.now())
			}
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

func sizeOf(files []storedFile) (all int64) {
	for _, file := range files {
		all += file.SizeBytes
	}
	return all
}

func damagedFile() error {
	return &contract.APIError{Status: http.StatusServiceUnavailable, Code: contract.CodeFileStoreBusy, RetryAfter: time.Second,
		Message: "the only copy of a named file can't be read or is damaged; upload it again and retry"}
}

// awaited returns the files a decision that may take most still waits for, and
// those with no good copy left. one reports that others have only one.
func (s *Store) awaited(files []storedFile, most time.Duration) (waits, lost []storedFile, one bool) {
	now, r, all := s.index.now(), s.errands, sizeOf(files)
	began := r.began(files, now)
	for part := range slices.Chunk(files, 256) {
		r.ask(part, all, now)
		kept := s.index.standings(part)
		var shared []fileCopies
		if s.cold != nil {
			shared = s.cold.copies.look(part)
		}
		for i, v := range r.look(part, kept, shared, most, began, now) {
			if v == single && kept[i] == alone {
				v = s.only(part[i], all <= largeFile, most, now)
			}
			switch v {
			case comes:
				waits = append(waits, part[i])
			case gone:
				lost = append(lost, part[i])
			case single:
				one = true
			}
		}
	}
	return waits, lost, one
}

// only says whether the queue's own copy of file can be the only one. A bad copy
// can be why nobody could fetch it, so it's read first: always if read is set,
// and otherwise once something came of it.
func (s *Store) only(file storedFile, read bool, most time.Duration, now time.Time) verdict {
	doubt, bad := s.doubted(file.key())
	if _, err := os.Lstat(filepath.Join(s.root, file.path())); missing(err) {
		return gone
	}
	sound, late := s.errands.known(file.key(), most, now)
	if bad || !late && (doubt || read && !sound) {
		s.doubt(file)
	}
	switch {
	case bad:
		return gone
	case !late && (doubt || read && !sound):
		return comes
	}
	return single
}

// damage is what reading the queue's own copy of a file came to. A new one says
// only that the copy is in doubt.
type damage struct {
	trouble
	of    storedFile
	wrong bool // the bytes are another file's
}

// doubted reports that the queue's own copy of a file has to be read, and bad
// that it doesn't count: its bytes are wrong, or can't be read.
func (s *Store) doubted(key string) (doubt, bad bool) {
	d, ok := s.damaged.Load(key)
	return ok, ok && d.(damage).bad()
}

func (d damage) bad() bool { return d.wrong || d.lasts() }

func (s *Store) bad(key string) bool {
	_, bad := s.doubted(key)
	return bad
}

// wrong reports that the queue's own copy of a file holds other bytes, which
// no later read changes.
func (s *Store) wrong(key string) bool {
	d, ok := s.damaged.Load(key)
	return ok && d.(damage).wrong
}

// spoiled counts the copies that don't count.
func (s *Store) spoiled() (n int) {
	for _, d := range s.damaged.Range {
		if d.(damage).bad() {
			n++
		}
	}
	return n
}

// doubt has the queue's own copy of file read, unless it is being read or was
// a moment ago. Only that reading decides what the copy is worth, so whoever
// had trouble with one may say so, and thousands may at once.
func (s *Store) doubt(file storedFile) {
	key := file.key()
	if _, busy := s.reading.LoadOrStore(key, true); busy {
		return
	}
	d, _ := s.damaged.LoadOrStore(key, damage{of: file})
	if t := d.(damage).trouble; t.resting(s.index.now()) {
		s.reading.Delete(key)
		return
	}
	go func() {
		defer s.reading.Delete(key)
		lane := &s.readers[slot(file.SizeBytes)]
		lane.Lock()
		defer lane.Unlock()
		s.read(file)
	}()
}

// read reads the queue's own copy of a file in doubt. A bad copy stops counting
// at once, and the next upload replaces it.
func (s *Store) read(file storedFile) {
	key, path := file.key(), filepath.Join(s.root, file.path())
	info, err := os.Lstat(path)
	if err == nil {
		if err = error(ErrIntegrity); !s.wrong(key) { // which no reading changes
			err = verifyPart(path, file.FileRef)
		}
	}
	lock := s.placement(file.SHA256)
	lock.Lock()
	defer lock.Unlock()
	if now, _ := os.Lstat(path); (info == nil) != (now == nil) || info != nil && !os.SameFile(info, now) {
		s.damaged.Delete(key) // replaced meanwhile
		return
	}
	was, known := s.damaged.Load(key)
	if !known {
		return
	}
	d := was.(damage)
	isBad := d.bad()
	switch {
	case missing(err):
		s.damaged.Delete(key)
	case err == nil:
		s.damaged.Delete(key)
		if isBad {
			s.counts(file)
		}
		s.errands.sound(key)
		return
	default:
		d.wrong = errors.Is(err, ErrIntegrity)
		d.fail(key, time.Time{}, s.index.now(), errandGap)
		s.damaged.Store(key, d)
		if isBad || !d.bad() {
			return
		}
		log.Printf("queue: the stored copy of %s is damaged, so it's replaced when it is uploaded again: %v", key, err)
	}
	if s.cold != nil {
		s.cold.copies.hotGone(key)
	}
	if file.wheel == "" {
		s.index.removed(file.SHA256, false)
	}
}

// lookAgain has the copies in doubt read again: the disk may have come round.
func (s *Store) lookAgain() {
	for _, d := range s.damaged.Range {
		s.doubt(d.(damage).of)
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

// lost reports that the queue's copy of a blob holds other bytes and no other
// copy is known.
func (s *Store) lost(sha string) bool {
	if !s.wrong(sha) || s.index.kept(sha) {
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
	goesOn verdict = iota // it has its copies
	single                // it has one, and goes ahead with it
	comes                 // a copy comes, or may
	gone                  // no good copy is left
)

// standing is where a file is with its second copy on other machines.
type standing int

const (
	alone     standing = iota // no other machine has it or can take it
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
	for i := range hs {
		switch hs[i].Trouble {
		case soon: // it is asked again
			hs[i].Trouble = yes
		case no:
			hs[i].Keeping = false
		}
	}
	has := slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Machine != storeName && h.counts() })
	switch {
	case slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Present && h.Keeping && !h.Barred }),
		PlaceCopies(uint64(ref.SizeBytes), false, hs).Keep != "":
		return coming
	case x.comesBack(ref.SHA256, hs):
		if b := x.fetchBack(ref); !b.lasts() || !b.resting(x.now()) {
			return coming
		}
		return elsewhere
	case has:
		return elsewhere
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

// inLine is a file that waits for its turn at a place.
type inLine struct {
	since time.Time // when it was first asked for
	all   int64     // the bytes the smallest decision waits for
	size  int64
}

// before orders the files that wait. The decision with the least to copy goes
// first, so a small result doesn't wait behind a huge submission. Every fourth
// turn goes to the file that has waited longest, so that one gets its turn too.
func (e *inLine) before(o *inLine, turn int) int {
	if turn%4 == 0 {
		return e.since.Compare(o.since)
	}
	return cmp.Or(cmp.Compare(e.all, o.all), cmp.Compare(e.size, o.size), e.since.Compare(o.since))
}

// errand is one file that decisions wait for. Its copy goes to the share ahead
// of everything else, at full speed and beside the driver, which may be reading
// a folder or a large file for minutes.
type errand struct {
	file storedFile
	inLine
	last  time.Time // when a decision last asked
	sound bool      // the queue's own copy was read right since
	safe  bool      // it had its copies when a decision last looked

	// On the share: one step copies the file or reads its copy back.
	step  step
	moved atomic.Int64 // during a step: when a byte last went to the share or came back
	there trouble
}

type step int

const (
	idle step = iota
	lined
	moving
)

// stuck reports a step that stands still.
func (e *errand) stuck(now time.Time) bool {
	return e.step == moving && now.Sub(time.Unix(0, e.moved.Load())) >= refusesFor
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

	nas    trouble
	full   int64 // the smallest file it had no room for
	fullAt time.Time
	went   int // decisions that went ahead with one copy of a file
	wentAt time.Time
}

// ask notes that a decision waits for files, which are part of all bytes.
func (r *errands) ask(files []storedFile, all int64, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.Sub(r.swept) > errandGap {
		maps.DeleteFunc(r.files, func(_ string, e *errand) bool { return e.step == idle && now.Sub(e.last) > forgets })
		r.swept = now
	}
	for _, file := range files {
		e := r.files[file.key()]
		if e == nil || e.step == idle && now.Sub(e.last) > forgets {
			e = &errand{file: file, inLine: inLine{now, all, file.SizeBytes}}
			r.files[file.key()] = e
		}
		e.last, e.all = now, min(e.all, all)
	}
}

// began is since when a decision has waited for any of its files.
func (r *errands) began(files []storedFile, now time.Time) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, file := range files {
		if e := r.files[file.key()]; e != nil && !e.safe && now.Sub(e.last) <= forgets && e.since.Before(now) {
			now = e.since
		}
	}
	return now
}

// look says what a decision that may take most does about each file, and lines
// up those the share needs. shared is empty without a share. A file that lost a
// copy has waited since the decision began, however long others have used it.
func (r *errands) look(files []storedFile, kept []standing, shared []fileCopies, most time.Duration, began, now time.Time) []verdict {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]verdict, len(files))
	for i, file := range files {
		e := r.files[file.key()]
		if kept[i] == safely || shared != nil && shared[i].coldGood() {
			if e != nil {
				e.safe = true
			}
			continue
		}
		if e == nil { // another decision just saw it done
			out[i] = comes
			continue
		}
		if e.safe {
			e.safe, e.sound, e.since = false, false, began
		}
		may := kept[i] == coming
		if shared != nil && (shared[i].hot || shared[i].cold != nil) {
			takes := r.takes(e, shared[i].cold == nil, now)
			if e.step == idle && !e.there.resting(now) && (takes == yes || len(r.line) < errandRunners) { // a few see whether it takes files again
				e.step = lined
				r.line = append(r.line, e)
			}
			may = may || takes != no
		}
		if out[i] = single; may && now.Sub(e.since) < most {
			out[i] = comes
		}
	}
	r.signal()
	return out
}

// takes reports whether the NAS can take e's file. The caller holds r.mu.
func (r *errands) takes(e *errand, needsRoom bool, now time.Time) answer {
	if e.stuck(now) || r.hangs(now) || needsRoom && r.hasNoRoom(e.size, now) {
		return no
	}
	return answers(&r.nas, &e.there, now)
}

// nasFails reports whether the NAS can't take any file now.
func (r *errands) nasFails(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hangs(now) || answers(&r.nas, &trouble{}, now) == no
}

func (r *errands) hangs(now time.Time) bool {
	return len(r.moving) == errandRunners && !slices.ContainsFunc(r.moving, func(e *errand) bool { return !e.stuck(now) })
}

// known reports whether the queue's own copy of a file was read right since a
// decision asked, and whether one that may take most is out of time.
func (r *errands) known(key string, most time.Duration, now time.Time) (sound, late bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.files[key]
	return e != nil && e.sound, e != nil && now.Sub(e.since) >= most
}

func (r *errands) sound(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.files[key]; e != nil {
		e.sound = true
	}
}

func (r *errands) wentAhead(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.went, r.wentAt = r.went+1, now
}

// renew hears that a file's bytes were stored again, which forgets what came of
// them before.
func (r *errands) renew(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.files[key]; e != nil {
		e.there, e.sound = trouble{}, true
	}
}

func (r *errands) hasNoRoom(size int64, now time.Time) bool {
	return !r.fullAt.IsZero() && size >= r.full && now.Sub(r.fullAt) < errandGap
}

// failedAt is when the NAS last didn't answer, as far as is known.
func (r *errands) failedAt(now time.Time) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hangs(now) || answers(&r.nas, &trouble{}, now) == no {
		return now
	}
	return r.nas.last
}

// health adds the decisions that went ahead with one copy.
func (r *errands) health(out *contract.FileCopiesHealth) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out.OneCopyDecisions, out.LastOneCopyDecision = r.went, r.wentAt
}

// inOrder sorts files that wait for a machine: those a decision waits for
// first.
func (r *errands) inOrder(files []string, turn int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	slices.SortFunc(files, func(a, b string) int {
		switch x, y := r.files[a], r.files[b]; {
		case x != nil && y != nil:
			return cmp.Or(x.before(&y.inLine, turn), cmp.Compare(a, b))
		case x != nil:
			return -1
		case y != nil:
			return 1
		}
		return cmp.Compare(a, b)
	})
}

// wanted reports whether a decision waits for a blob, or just did.
func (r *errands) wanted(sha string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.files[sha]
	return e != nil && !e.safe && now.Sub(e.last) <= forgets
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
		if e.size > largeFile && !e.stuck(now) {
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
		if (large < errandRunners/2 || e.size <= largeFile) && (next < 0 || e.before(&r.line[next].inLine, r.turn) < 0) {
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
	e.step = moving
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
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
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
	for ctx.Err() == nil {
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
		if canceled := ctx.Err(); canceled != nil {
			r.end(e, canceled, tried, c.clock.Now())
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
		c.hot.doubt(file)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case good:
		r.nas = trouble{}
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
		_, err = c.readCopy(ctx, root, e.file, t, false)
	}
	return true, c.ends(ctx, root, err), err
}

// CopiesHealth counts the files by their copies where there is no NAS.
func (s *Store) CopiesHealth() contract.FileCopiesHealth {
	c := s.Holdings().Copies
	out := contract.FileCopiesHealth{State: "ready", Reason: c.Waiting,
		Counts: &contract.FileCopyCounts{Files: c.Safe + c.Under + c.None, OneCopy: c.Under, QueueDiskOnly: c.Under,
			QueueDiskOnlyBytes: c.UnderBytes, NoCopy: c.None, Unreadable: s.spoiled()}}
	s.errands.health(&out)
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
