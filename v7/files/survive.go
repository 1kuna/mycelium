package files

import (
	"context"
	"errors"
	"log"
	"maps"
	"net/http"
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
	keeperWait   = 15 * time.Minute // for one file, on a machine that says it is fetching it
	shareStalled = 15 * time.Second // without one byte written to the share
	shareRest    = 10 * time.Second // after the share refused a file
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
	over := time.NewTimer(protectWait)
	defer over.Stop()
	for {
		waits := files[:0:0]
		for _, f := range files {
			if safe, coming := s.outlives(f.FileRef); !safe && coming {
				waits = append(waits, f)
			}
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
		case <-time.After(protectPoll):
		}
	}
}

// outlives reports whether ref has the copies it needs, and otherwise whether
// one is on its way.
func (s *Store) outlives(ref contract.FileRef) (safe, coming bool) {
	if safe, coming = s.index.outlives(ref); safe || s.cold == nil {
		return safe, coming
	}
	onShare, toShare := s.cold.outlives(ref)
	return onShare, coming || toShare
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

func (x *index) outlives(ref contract.FileRef) (safely, coming bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.active() {
		return false, false
	}
	now := x.now()
	x.look(now)
	x.hear()
	hs := x.holdersOf(ref.SHA256, ref.SizeBytes, true, false)
	if safe(hs) {
		delete(x.slow, ref.SHA256)
		return true, false
	}
	coming = PlaceCopies(uint64(ref.SizeBytes), false, hs).Keep != ""
	for _, h := range hs {
		coming = coming || h.Present && h.Keeping && !h.Barred
	}
	if !coming {
		return false, false
	}
	since, waited := x.slow[ref.SHA256]
	if !waited {
		if x.slow == nil {
			x.slow = map[string]time.Time{}
		}
		x.slow[ref.SHA256], since = now, now
	}
	return false, now.Sub(since) < keeperWait
}

// asked are the files a decision waits for. They go to the share ahead of
// everything else, at full speed and beside the driver, which may be reading
// a folder or a large file for minutes.
type asked struct {
	files   []storedFile
	wake    chan struct{}
	working int
	until   time.Time    // the share refused one: ask nothing before this
	moved   atomic.Int64 // when a byte last went to the share for one of them
}

const askedCopiers = 4

func (c *ColdTier) outlives(ref contract.FileRef) (safe, coming bool) {
	l, now := &c.copies, c.clock.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	f := l.files[ref.SHA256]
	if f == nil { // the first scan hasn't come to it
		f = l.entry(blobFile(ref))
		f.hot = true
	}
	switch {
	case f.coldGood():
		return true, false
	case !f.hotGood() || f.tries >= 2 || now.Before(l.asked.until):
		return false, false
	case !f.asked:
		if l.asked.working == 0 && len(l.asked.files) == 0 {
			l.asked.moved.Store(now.UnixNano())
		}
		l.entry(f.file).asked = true
		l.asked.files = append(l.asked.files, f.file)
		l.asked.signal()
	}
	return false, now.Sub(time.Unix(0, l.asked.moved.Load())) < shareStalled
}

func (a *asked) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (c *ColdTier) serveAsked(ctx context.Context, paused func() bool) {
	l := &c.copies
	for {
		l.mu.Lock()
		if len(l.asked.files) == 0 {
			l.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-l.asked.wake:
			}
			continue
		}
		file := l.asked.files[0]
		l.asked.files = l.asked.files[1:]
		if len(l.asked.files) > 0 {
			l.asked.signal()
		}
		l.asked.working++
		l.mu.Unlock()

		l.asked.moved.Store(c.clock.Now().UnixNano())
		refused, err := c.saveAsked(ctx, file, paused)
		if ctx.Err() != nil {
			return
		}
		l.mu.Lock()
		l.asked.working--
		f := l.entry(file)
		f.asked = false
		switch {
		case err == nil:
		case refused:
			l.asked.until = c.clock.Now().Add(shareRest)
		default:
			var source sourceError
			f.tries, f.bad = f.tries+1, f.bad || errors.As(err, &source)
			l.held = append(l.held, file) // the driver tries again next minute
		}
		l.mu.Unlock()
		if err != nil {
			log.Printf("queue: could not copy %s to the share at once: %v", file.key(), err)
		}
	}
}

// saveAsked copies one file. refused says that the share takes none at all.
func (c *ColdTier) saveAsked(ctx context.Context, file storedFile, paused func() bool) (refused bool, err error) {
	if paused() {
		return true, errColdPaused
	}
	root, err := c.openShare()
	if err != nil {
		return true, err
	}
	defer root.Close()
	if cold, ok := c.copies.cold(file.key()); ok && !cold.checked {
		_, err = c.readCopy(ctx, root, file, nil)
	} else if !ok {
		_, err = c.saveOne(ctx, root, file, paused, nil)
	}
	var floor *nasFloorError
	return c.ends(ctx, root, err) || errors.As(err, &floor), err
}

// stampWriter notes that bytes still move.
type stampWriter struct {
	clock contract.Clock
	at    *atomic.Int64
}

func (w stampWriter) Write(p []byte) (int, error) {
	w.at.Store(w.clock.Now().UnixNano())
	return len(p), nil
}
