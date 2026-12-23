package files

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// scanEvery spaces full comparisons of the index with both disks. Files
// are followed as they land and go; the comparison catches the rest.
const scanEvery = time.Hour

// fileCopies is where one indexed file's bytes are.
type fileCopies struct {
	ref  contract.FileRef
	hot  bool
	cold *coldCopy
	bad  bool // the local copy could not be read back
}

// copyList follows which files the share still lacks. mu is never held
// across disk or share I/O.
type copyList struct {
	wake chan struct{} // a file landed

	mu        sync.Mutex
	files     map[string]*fileCopies
	touched   map[string]bool // digests that changed during a scan; nil outside one
	landings  bool            // files landed since the checkpoints were last read
	urgent    []contract.FileRef
	fresh     []contract.FileRef
	backlog   []contract.FileRef
	held      []contract.FileRef // no room or busy: tried again next minute
	unindexed []contract.FileRef // on the share under no index row

	scanned    bool
	state      string
	reason     string
	lastCopied time.Time

	// The driver's own, used by one goroutine.
	nextScan, nextDemote time.Time
}

func (l *copyList) entry(ref contract.FileRef) *fileCopies {
	if l.touched != nil {
		l.touched[ref.SHA256] = true
	}
	f := l.files[ref.SHA256]
	if f == nil {
		f = &fileCopies{ref: ref}
		l.files[ref.SHA256] = f
	}
	return f
}

func (l *copyList) landed(ref contract.FileRef) {
	l.mu.Lock()
	f := l.entry(ref)
	f.ref, f.hot, f.bad = ref, true, false
	l.fresh, l.landings = append(l.fresh, ref), true
	l.mu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *copyList) copied(ref contract.FileRef, c coldCopy) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entry(ref).cold = &c
}

// change edits a file already followed. One that isn't stays unknown.
func (l *copyList) change(sha string, edit func(*fileCopies)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.files[sha]; f != nil {
		edit(l.entry(f.ref))
	}
}

func (l *copyList) hotGone(sha string)  { l.change(sha, func(f *fileCopies) { f.hot = false }) }
func (l *copyList) coldGone(sha string) { l.change(sha, func(f *fileCopies) { f.cold = nil }) }

func (l *copyList) forget(sha string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.touched != nil {
		l.touched[sha] = true
	}
	delete(l.files, sha)
}

func (l *copyList) cold(sha string) (coldCopy, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.files[sha]; f != nil && f.cold != nil {
		return *f.cold, true
	}
	return coldCopy{}, false
}

// doubled yields the share's copy of each file that is on both disks.
func (l *copyList) doubled() iter.Seq[coldCopy] {
	return func(yield func(coldCopy) bool) {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, f := range l.files {
			if f.hot && f.cold != nil && !yield(*f.cold) {
				return
			}
		}
	}
}

// unreadable records a local file whose own bytes are the failure.
func (l *copyList) unreadable(ref contract.FileRef, err error) bool {
	var source sourceError
	if !errors.As(err, &source) && !errors.Is(err, ErrIntegrity) {
		return false
	}
	log.Printf("queue: could not read the local copy of %s for its second copy: %v", ref.SHA256, err)
	l.change(ref.SHA256, func(f *fileCopies) { f.bad = true })
	return true
}

func (l *copyList) report(state string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.state, l.reason = state, ""
	if err != nil {
		l.reason = copyReason(err)
	}
}

// copyReason keeps private paths out of health. The log has the cause.
func copyReason(err error) string {
	var floor *nasFloorError
	if errors.As(err, &floor) {
		return floor.Error()
	}
	return "the share or the file index is unavailable, see queue log"
}

// pass makes room if the local disk is short, then copies what the share
// lacks. It reports whether more work is ready at once.
func (c *ColdTier) pass(ctx context.Context, paused func() bool) (bool, error) {
	l := &c.copies
	now := c.clock.Now()
	if !now.Before(l.nextDemote) {
		l.nextDemote = now.Add(time.Minute)
		l.mu.Lock()
		l.backlog, l.held = append(l.held, l.backlog...), nil
		l.mu.Unlock()
		count, bytes, err := c.demote(ctx, paused)
		if count > 0 {
			log.Printf("queue: cold tier demoted %d verified blobs (%d content bytes)", count, bytes)
		}
		if err != nil {
			l.nextScan = time.Time{}
			return false, err
		}
	}
	if !now.Before(l.nextScan) {
		if err := c.scan(ctx, paused); err != nil {
			return false, err
		}
		l.nextScan = now.Add(scanEvery)
	}
	ref, ok := c.nextMissing()
	if !ok && len(l.unindexed) == 0 {
		if l.held == nil { // a hold keeps its reason
			l.report("ready", nil)
		}
		return false, nil
	}
	root, err := c.open()
	if err != nil {
		if ok {
			l.hold(ref)
		}
		l.nextScan = time.Time{} // whatever returns may not be what left
		return false, err
	}
	defer root.Close()
	if !ok {
		return c.adoptNext(ctx, root)
	}
	l.report("copying", nil)
	for ; ok; ref, ok = c.nextMissing() {
		if paused() || ctx.Err() != nil {
			l.hold(ref)
			return false, ctx.Err()
		}
		prepared, _, err := c.saveOne(ctx, root, ref, paused)
		var floor *nasFloorError
		switch {
		case prepared:
		case l.unreadable(ref, err):
		case errors.As(err, &floor) && !floor.atFloor():
			l.hold(ref) // a smaller file may still fit
			l.report("waiting", err)
		case err != nil:
			l.hold(ref)
			if errors.Is(err, errColdPaused) {
				return false, nil
			}
			return false, err
		default:
			l.hold(ref) // expired or changed meanwhile, which next minute settles
		}
		// Room for uploads comes before a backlog that can take hours.
		if !c.clock.Now().Before(l.nextDemote) {
			break
		}
	}
	return true, nil
}

func (c *ColdTier) saveOne(ctx context.Context, root *os.Root, ref contract.FileRef, paused func() bool) (prepared, removed bool, err error) {
	src, info, _, err := openBlob(c.hot.root, ref.SHA256, ref.SizeBytes)
	if err != nil {
		return false, false, sourceError{err}
	}
	if src == nil {
		c.copies.hotGone(ref.SHA256)
		return false, false, nil
	}
	defer src.Close()
	path := blobPath("", ref.SHA256)
	current, err := root.Lstat(path)
	if err != nil && !missing(err) {
		return false, false, err
	}
	if current != nil && !current.Mode().IsRegular() {
		return false, false, fmt.Errorf("blob %s on the share is not a regular file", ref.SHA256)
	}
	return c.save(ctx, root, src, info, path, ref, current, paused)
}

func (l *copyList) hold(ref contract.FileRef) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held = append(l.held, ref)
}

// nextMissing picks the next file to copy: what an unfinished job would
// resume from, then new files, then the backlog.
func (c *ColdTier) nextMissing() (contract.FileRef, bool) {
	l := &c.copies
	l.mu.Lock()
	refresh := l.landings
	l.landings = false
	l.mu.Unlock()
	if refresh {
		if live, err := c.index.LiveCheckpoints(); err != nil {
			log.Printf("queue: could not read live checkpoints, copying in order: %v", err)
		} else {
			l.mu.Lock()
			l.urgent = live
			l.mu.Unlock()
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, list := range []*[]contract.FileRef{&l.urgent, &l.fresh, &l.backlog} {
		for len(*list) > 0 {
			ref := (*list)[0]
			*list = (*list)[1:]
			if f := l.files[ref.SHA256]; f != nil && f.hot && f.cold == nil && !f.bad {
				return f.ref, true
			}
		}
	}
	return contract.FileRef{}, false
}

// scan compares the index with the names and sizes on both disks. It reads
// no contents: a name on the share means a complete, synced copy.
func (c *ColdTier) scan(ctx context.Context, paused func() bool) error {
	root, err := c.open()
	if err != nil {
		return err
	}
	defer root.Close()
	l := &c.copies
	l.mu.Lock()
	l.touched = map[string]bool{}
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.touched = nil
		l.mu.Unlock()
	}()
	cold := map[string]os.FileInfo{}
	shards, err := readDir(root, "blobs")
	if err != nil {
		return err
	}
	for _, shard := range shards {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if paused() {
			return errColdPaused
		}
		names, err := readDir(root, filepath.Join("blobs", shard.Name()))
		if err != nil {
			return err
		}
		for _, name := range names {
			if !validSHA(name.Name()) {
				continue
			}
			info, err := root.Lstat(filepath.Join("blobs", shard.Name(), name.Name()))
			if missing(err) {
				continue
			}
			if err != nil {
				return err
			}
			if info.Mode().IsRegular() {
				cold[name.Name()] = info
			}
		}
	}
	if err := c.checkVolume(root); err != nil {
		return err
	}
	hot, _ := c.hot.list()
	refs, err := c.index.OldestFiles() // after the share, so its new files have their rows
	if err != nil {
		return err
	}
	ready := c.clock.Now().Add(coldMinAge)

	l.mu.Lock()
	defer l.mu.Unlock()
	old := l.files
	l.files = make(map[string]*fileCopies, len(refs))
	for _, ref := range refs {
		sha := ref.SHA256
		info := cold[sha]
		delete(cold, sha)
		if l.touched[sha] {
			continue // the events since are newer than the listings
		}
		f := &fileCopies{ref: ref}
		size, here := hot[sha]
		f.hot = here && size == ref.SizeBytes
		if info != nil && info.Size() == ref.SizeBytes {
			f.cold = &coldCopy{info, ready}
			if was := old[sha]; was != nil && was.cold != nil && os.SameFile(was.cold.info, info) && was.cold.info.ModTime().Equal(info.ModTime()) {
				f.cold = was.cold
			}
		}
		l.files[sha] = f
	}
	for sha := range l.touched {
		if f := old[sha]; f != nil {
			l.files[sha] = f
		}
		delete(cold, sha)
	}
	l.backlog, l.held, l.unindexed = refs, nil, nil
	if !c.restoring.Load() {
		for sha, info := range cold {
			l.unindexed = append(l.unindexed, contract.FileRef{SHA256: sha, SizeBytes: info.Size()})
		}
	}
	l.scanned, l.landings = true, true
	return nil
}

func readDir(root *os.Root, name string) ([]os.DirEntry, error) {
	dir, err := root.Open(name)
	if missing(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	return dir.ReadDir(-1)
}

// adoptNext gives one unindexed file on the share an index row. A database
// restored from a backup has no rows for files stored after it. With a row
// the file can be read and named again, and ordinary retention removes it.
func (c *ColdTier) adoptNext(ctx context.Context, root *os.Root) (bool, error) {
	l := &c.copies
	l.mu.Lock()
	ref := l.unindexed[len(l.unindexed)-1]
	l.unindexed = l.unindexed[:len(l.unindexed)-1]
	more := len(l.unindexed) > 0
	l.mu.Unlock()
	l.report("indexing", nil)
	path := blobPath("", ref.SHA256)
	owed, err := c.index.ReclaimPending(ref.SHA256)
	if err != nil || owed {
		return more, err // expired: its removal is already ordered
	}
	err = c.verify(root, path, ref, ctx)
	if missing(err) {
		return more, nil
	}
	damaged := errors.Is(err, ErrIntegrity)
	if err != nil && !damaged {
		return more, err
	}
	if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
		return more, nil
	}
	defer c.mutations.Delete(ref.SHA256)
	release, err := c.hot.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return more, err
	}
	defer release()
	info, err := root.Lstat(path)
	if missing(err) {
		return more, nil
	}
	if err != nil {
		return more, err
	}
	if _, indexed, err := c.index.IndexedFile(ref.SHA256); indexed || err != nil {
		return more, err
	}
	if owed, err := c.index.ReclaimPending(ref.SHA256); owed || err != nil {
		return more, err
	}
	if damaged {
		log.Printf("queue: removed damaged file %s from the share: no index row names it", ref.SHA256)
		return more, root.Remove(path)
	}
	if err := c.checkVolume(root); err != nil {
		return more, err
	}
	if c.hot.stored != nil {
		if err := c.hot.stored(ref); err != nil {
			return more, err
		}
	}
	if err := unlink(c.hot.gonePath(ref.SHA256)); err != nil {
		return more, err
	}
	log.Printf("queue: indexed file %s (%d bytes) found on the share; retention removes it unless a job names it", ref.SHA256, ref.SizeBytes)
	l.copied(ref, coldCopy{info, c.clock.Now().Add(coldMinAge)})
	return more, nil
}

// Health counts the indexed files by how many durable copies they have.
// Two machines that keep a file for the queue count as its second copy.
func (c *ColdTier) Health() contract.FileCopiesHealth {
	l := &c.copies
	l.mu.Lock()
	out := contract.FileCopiesHealth{State: l.state, Reason: l.reason, LastCopied: l.lastCopied}
	var single []fileCopies
	counts := contract.FileCopyCounts{Files: len(l.files), Unindexed: len(l.unindexed)}
	for _, f := range l.files {
		if f.bad {
			counts.Unreadable++
		}
		if !f.hot || f.cold == nil {
			single = append(single, *f)
		}
	}
	scanned := l.scanned
	l.mu.Unlock()
	if !scanned {
		if out.State == "" {
			out.State = "starting"
		}
		return out
	}
	for _, f := range single {
		if kept, _ := c.hot.index.elsewhere(f.ref.SHA256, f.ref.SizeBytes); kept {
			continue
		}
		switch {
		case f.hot:
			counts.QueueDiskOnly++
			counts.QueueDiskOnlyBytes += f.ref.SizeBytes
		case f.cold != nil:
			counts.NASOnly++
		default:
			counts.NoCopy++
		}
	}
	counts.OneCopy = counts.QueueDiskOnly + counts.NASOnly
	out.Counts = &counts
	return out
}

// turn makes a background copy work at most half the time: after each MiB
// it rests as long as its reads and writes took. A busy disk or share makes
// them slower and so the rests longer. Time spent waiting for the
// configured rate counts as rest. While uploads need room it doesn't rest.
type turn struct {
	ctx     context.Context
	clock   contract.Clock
	yield   func() bool
	src     *os.File
	start   time.Time
	busy    time.Duration
	bytes   int64
	read    int64
	restore func()
}

func newTurn(ctx context.Context, clock contract.Clock, src *os.File, yield func() bool) *turn {
	return &turn{ctx: ctx, clock: clock, yield: yield, src: src, start: clock.Now(), restore: localfs.BackgroundIO()}
}

func (t *turn) end() { t.restore() }

type turnReader struct {
	*turn
	r io.Reader
}

type turnWriter struct {
	*turn
	w io.Writer
}

func (t *turn) reader(r io.Reader) io.Reader { return turnReader{t, r} }
func (t *turn) writer(w io.Writer) io.Writer { return turnWriter{t, w} }

func (t turnReader) Read(p []byte) (int, error) {
	at := t.clock.Now()
	n, err := t.r.Read(p)
	t.busy += t.clock.Now().Sub(at)
	return n, err
}

func (t turnWriter) Write(p []byte) (int, error) {
	at := t.clock.Now()
	n, err := t.w.Write(p)
	now := t.clock.Now()
	t.busy += now.Sub(at)
	t.bytes += int64(n)
	if err != nil || t.bytes < mib {
		return n, err
	}
	// A backlog must not push working files out of the page cache.
	dropCached(t.src, t.read, t.bytes)
	t.read += t.bytes
	rest := 2*t.busy - now.Sub(t.start)
	if rest > 0 && t.yield() {
		select {
		case <-t.ctx.Done():
			return n, t.ctx.Err()
		case <-t.clock.After(rest):
		}
	}
	t.start, t.busy, t.bytes = t.clock.Now(), 0, 0
	return n, nil
}
