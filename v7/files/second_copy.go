package files

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// scanEvery spaces full comparisons of the index with both disks. Files
// are followed as they land and go; the comparison catches the rest.
const scanEvery = time.Hour

// storedFile is one file the queue keeps: a blob its index names, or a
// project wheel, which has no index row and never expires.
type storedFile struct {
	contract.FileRef
	wheel string // path below the store's root; empty for a blob
}

func blobFile(ref contract.FileRef) storedFile { return storedFile{FileRef: ref} }

// path is the file's name below either root.
func (f storedFile) path() string {
	if f.wheel != "" {
		return f.wheel
	}
	return blobPath("", f.SHA256)
}

func (f storedFile) key() string {
	if f.wheel != "" {
		return f.wheel
	}
	return f.SHA256
}

func (f storedFile) open(root string) (*os.File, os.FileInfo, error) {
	if f.wheel == "" {
		file, info, _, err := openBlob(root, f.SHA256, f.SizeBytes)
		return file, info, err
	}
	file, err := os.Open(filepath.Join(root, f.wheel))
	if missing(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	file, info, _, err := checkedBlob(file, f.SizeBytes)
	return file, info, err
}

// fileCopies is where one file's bytes are.
type fileCopies struct {
	file   storedFile
	hot    bool // the queue's own copy is good, as far as is known
	tries  int  // failures since the last scan: after two, that waits for the next
	cold   *coldCopy
	rotten fs.FileInfo // the share's file failed its check and needs replacing
	reread bool        // its copy on the share is to be read back, though it counts
}

func (f fileCopies) coldGood() bool { return f.cold != nil && f.cold.checked }

// copyList follows which files the share still lacks. mu is never held
// across disk or share I/O.
type copyList struct {
	wake chan struct{} // a file landed

	mu        sync.Mutex
	files     map[string]*fileCopies
	touched   map[string]bool // keys that changed during a scan; nil outside one
	landings  bool            // files landed since the checkpoints were last read
	urgent    []storedFile
	fresh     []storedFile
	backlog   []storedFile
	held      []storedFile       // no room or busy: tried again next minute
	unchecked []storedFile       // found on the share: read back once, after all copying
	unindexed []contract.FileRef // on the share under no index row
	rowless   []contract.FileRef // the same, after a try at giving them one failed

	scanned       bool
	state         string
	reason        atomic.Pointer[string]
	lastCopied    time.Time
	comparisonDue time.Time

	proven provenCopies

	// The driver's own, used by one goroutine.
	nextScan, nextMinute time.Time

	// Why files wait, for health. A trouble never ends a pass.
	scanTrouble, roomTrouble error
	floor                    *nasFloorError // the share's, until next minute
	indexBusy                bool           // the index refused a row, until next minute
	refusals                 int            // failures since the last scan
	partial                  bool           // the last scan could not list some folder
}

func (l *copyList) entry(file storedFile) *fileCopies {
	key := file.key()
	if l.touched != nil {
		l.touched[key] = true
	}
	f := l.files[key]
	if f == nil {
		f = &fileCopies{file: file}
		l.files[key] = f
	}
	return f
}

func (l *copyList) landed(file storedFile) {
	l.mu.Lock()
	f := l.entry(file)
	f.file, f.hot, f.tries = file, true, 0
	l.mu.Unlock()
	l.queue(file)
}

// queue asks for a copy of file ahead of the backlog.
func (l *copyList) queue(file storedFile) {
	l.mu.Lock()
	l.fresh, l.landings = append(l.fresh, file), true
	l.mu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *copyList) copied(file storedFile, c coldCopy) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f := l.entry(file)
	f.cold, f.rotten = &c, nil
	if c.checked {
		f.tries = 0
	}
	if !c.checked || f.reread {
		l.unchecked = append(l.unchecked, file)
	}
}

// change edits a file already followed. One that isn't stays unknown.
func (l *copyList) change(key string, edit func(*fileCopies)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.files[key]; f != nil {
		edit(l.entry(f.file))
	}
}

func (l *copyList) hotGone(key string)  { l.change(key, func(f *fileCopies) { f.hot = false }) }
func (l *copyList) coldGone(key string) { l.change(key, func(f *fileCopies) { f.cold = nil }) }

// expired follows the removal of a blob's bytes. The same bytes may have
// been stored again meanwhile, and those need a copy of their own.
func (l *copyList) expired(sha string) {
	l.mu.Lock()
	if l.touched != nil {
		l.touched[sha] = true // even if unknown: the first scan after a start may have listed it
	}
	f := l.files[sha]
	again := f != nil && f.hot
	if f != nil {
		f = l.entry(f.file)
		f.cold, f.rotten, f.tries = nil, nil, 0
		if !again {
			delete(l.files, sha)
		}
	}
	l.mu.Unlock()
	if again {
		l.queue(f.file)
	}
}

// readAgain is how long a copy that was read back stands in for the last other
// one.
const readAgain = 5 * time.Minute

// readBack reports whether the share has a copy, and one that was read back
// right after since. It has that done if it wasn't.
func (l *copyList) readBack(sha string, since time.Time) (good, there bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f := l.files[sha]
	if f == nil || f.cold == nil {
		return false, false
	}
	good = f.cold.read.After(since)
	if !good && !f.reread {
		f.reread = true
		l.unchecked = append(l.unchecked, f.file)
		select {
		case l.wake <- struct{}{}:
		default:
		}
	}
	return good, true
}

func (l *copyList) get(key string) fileCopies {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.files[key]; f != nil {
		return *f
	}
	return fileCopies{}
}

func (l *copyList) cold(key string) (coldCopy, bool) {
	if f := l.get(key); f.cold != nil {
		return *f.cold, true
	}
	return coldCopy{}, false
}

// doubled yields the share's copy of each blob that is on both disks.
func (l *copyList) doubled() iter.Seq[coldCopy] {
	return func(yield func(coldCopy) bool) {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, f := range l.files {
			if f.file.wheel == "" && f.hot && f.cold != nil && !yield(*f.cold) {
				return
			}
		}
	}
}

// recheck schedules repair of this exact replacement on the next try.
// Checking bad bytes first would spend the second try without repairing it.
func (c *ColdTier) recheck(file storedFile, replacement fs.FileInfo, lookupErr error) {
	l := &c.copies
	l.proven.drop(file)
	l.change(file.key(), func(f *fileCopies) { f.cold, f.rotten = nil, replacement })
	if lookupErr == nil && l.get(file.key()).hot { // demote counts lookup errors itself
		c.refuse(file, errCopyChanged)
	}
}

// distrust stops counting the share's copy of file, whose bytes at info
// could not be read back right. The record goes first, so nothing that
// stops the repair makes the copy good again.
func (l *copyList) distrust(file storedFile, info fs.FileInfo) {
	l.proven.drop(file)
	var again bool
	l.change(file.key(), func(f *fileCopies) {
		if f.cold != nil && info != nil && !sameCopy(f.cold.info, info) {
			return // replaced meanwhile
		}
		f.cold, f.rotten = nil, info
		f.tries++
		again = f.hot
	})
	if again {
		l.queue(file)
	}
}

// refuse puts one file off after a failure on either disk: once until next
// minute, then until the next scan.
func (c *ColdTier) refuse(file storedFile, err error) {
	c.heard(file, false, err)
	l := &c.copies
	l.mu.Lock()
	if l.refusals++; l.refusals <= loggedRefusals {
		log.Printf("queue: could not copy %s to the share or make room of it: %v", file.key(), err)
	}
	l.mu.Unlock()
	l.change(file.key(), func(f *fileCopies) { f.tries++ })
	l.hold(file)
}

// unsettled reports whether a file that failed still lacks a good copy.
func (l *copyList) unsettled() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, f := range l.files {
		if f.tries > 0 && !f.coldGood() {
			return true
		}
	}
	return false
}

// loggedRefusals keeps a share that refuses everything out of the log.
const loggedRefusals = 20

// ends reports whether err may end the pass: the queue is stopping or
// paused, or the share is gone. Every other failure costs only the file,
// folder or record it happened to, and the pass goes on with the rest.
func (c *ColdTier) ends(ctx context.Context, root *os.Root, err error) bool {
	if err == nil {
		return false
	}
	return ctx.Err() != nil || errors.Is(err, errColdPaused) || errors.Is(err, errShareGone) || c.checkVolume(root) != nil
}

// errShareGone marks a share that failed its check, which may pass again by
// the time the error is looked at.
var errShareGone = errors.New("the share is unavailable")

func (l *copyList) report(state string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.state = state
	if err == nil {
		l.reason.Store(nil)
	} else {
		reason := copyReason(err)
		l.reason.Store(&reason)
	}
}

// ColdWait reads only the last published assessment, even during a mount outage.
func (s *Store) ColdWait() string {
	if s.cold != nil {
		if reason := s.cold.copies.reason.Load(); reason != nil {
			return *reason
		}
	}
	return ""
}

// copyReason keeps private paths out of health. The log has the cause.
func copyReason(err error) string {
	var floor *nasFloorError
	switch {
	case errors.As(err, &floor):
		return floor.Error()
	case errors.Is(err, errShareGone):
		return "the share is unavailable, see queue log"
	}
	return "some files could not be read, copied or indexed, see queue log"
}

// pass makes room if the local disk is short and copies what the share
// lacks, then spends one step on files already there. It reports whether
// more work is ready at once. Only ends can cut it short.
func (c *ColdTier) pass(ctx context.Context, paused func() bool) (again bool, err error) {
	l := &c.copies
	defer func() {
		if err != nil && ctx.Err() == nil && !errors.Is(err, errColdPaused) {
			// A share that was away may not hold what it did.
			l.nextScan = time.Time{}
		}
	}()
	root, err := c.openShare()
	if err != nil {
		return false, err
	}
	defer root.Close()
	if err := c.eachMinute(ctx, root, paused); err != nil {
		return false, err
	}
	if !c.clock.Now().Before(l.nextScan) {
		l.scanTrouble = c.scan(ctx, root, paused)
		now := c.clock.Now() // a scan can take longer than the time between two
		l.nextScan = now.Add(scanEvery)
		if c.ends(ctx, root, l.scanTrouble) {
			l.nextScan = now
			return false, l.scanTrouble
		}
		if l.scanTrouble != nil {
			log.Printf("queue: could not compare the index with both disks, copying what is known: %v", l.scanTrouble)
			l.nextScan = now.Add(time.Minute)
		}
	}
	moreCopies, err := c.copyMissing(ctx, root, paused, c.clock.Now().Add(time.Minute))
	if err != nil {
		return false, err
	}
	if !c.clock.Now().Before(l.nextScan) {
		return true, nil
	}
	var checked bool
	if !moreCopies {
		if len(l.unindexed) > 0 && !l.indexBusy {
			checked, err = true, c.adoptNext(ctx, root, paused)
		} else {
			checked, err = c.checkCopies(ctx, root, paused)
		}
	}
	if err != nil {
		return false, err
	}
	// Give replication and routine cleanup a minute each, finishing the
	// file already in progress. Between turns, run the normal driver.
	now := c.clock.Now()
	if !now.Before(l.nextScan) {
		return true, nil
	}
	until := now.Add(time.Minute)
	if l.nextScan.Before(until) {
		until = l.nextScan
	}
	moreRoom, err := c.makeRoom(ctx, root, paused, until, true)
	if err != nil {
		return false, err
	}
	if moreCopies || checked || moreRoom {
		return true, nil
	}
	l.mu.Lock()
	held := len(l.held)
	l.mu.Unlock()
	switch trouble := cmp.Or(l.scanTrouble, l.roomTrouble); {
	case trouble != nil:
		l.report("waiting", trouble)
	case l.floor != nil:
		l.report("waiting", l.floor)
	case l.partial || l.unsettled() || c.hot.spoiled() > 0 || len(l.unindexed)+len(l.rowless) > 0:
		l.report("waiting", errors.New("some files failed"))
	case held > 0:
		l.report("copying", nil) // settles next minute
	default:
		l.report("ready", nil)
	}
	return false, nil
}

func (c *ColdTier) openShare() (*os.Root, error) {
	root, err := c.open()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errShareGone, err)
	}
	return root, nil
}

// eachMinute lines up what was put off and makes local room.
func (c *ColdTier) eachMinute(ctx context.Context, root *os.Root, paused func() bool) error {
	l := &c.copies
	now := c.clock.Now()
	if now.Before(l.nextMinute) {
		return nil
	}
	l.nextMinute = now.Add(time.Minute)
	l.floor, l.indexBusy = nil, false
	c.hot.lookAgain()
	var rowless, ready []contract.FileRef
	for _, ref := range l.rowless {
		if l.proven.knows(blobFile(ref)) {
			ready = append(ready, ref)
		} else {
			rowless = append(rowless, ref) // not read back right: waits for the scan
		}
	}
	l.mu.Lock()
	l.backlog, l.held = append(l.held, l.backlog...), nil
	l.unindexed, l.rowless = append(l.unindexed, ready...), rowless
	l.mu.Unlock()
	_, err := c.makeRoom(ctx, root, paused, time.Time{}, false)
	return err
}

func (c *ColdTier) makeRoom(ctx context.Context, root *os.Root, paused func() bool, until time.Time, routine bool) (bool, error) {
	l := &c.copies
	count, bytes, err := c.demote(ctx, paused, until, routine)
	if errors.Is(err, errColdPressure) {
		// The routine read has closed its local file before we get here.
		n, more, pressureErr := c.demote(ctx, paused, time.Time{}, false)
		count, bytes, err = count+n, bytes+more, pressureErr
	}
	if count > 0 {
		log.Printf("queue: cold tier demoted %d verified blobs (%d content bytes)", count, bytes)
	}
	if c.ends(ctx, root, err) {
		return false, err
	}
	if l.roomTrouble = err; err != nil {
		log.Printf("queue: could not make local room, trying again in a minute: %v", err)
	}
	return routine && err == nil && (count > 0 || !c.clock.Now().Before(until)), nil
}

// copyMissing gives every file without a copy one, making room even
// during a copy: room for uploads comes before a backlog that can take hours.
// It reports when the driver should give copying another turn.
func (c *ColdTier) copyMissing(ctx context.Context, root *os.Root, paused func() bool, until time.Time) (bool, error) {
	l := &c.copies
	for copied := false; ; copied = true {
		if err := c.eachMinute(ctx, root, paused); err != nil {
			return false, err
		}
		if l.floor != nil && l.floor.atFloor() {
			return false, nil // no file fits
		}
		now := c.clock.Now()
		if copied && (!now.Before(l.nextScan) || !until.IsZero() && !now.Before(until)) {
			return true, nil
		}
		file, ok := c.nextMissing()
		if !ok {
			return false, nil
		}
		l.report("copying", nil)
		if err := ctx.Err(); err != nil || paused() {
			l.hold(file)
			return false, cmp.Or(err, errColdPaused)
		}
		prepared, err := c.saveOne(ctx, root, file, paused, c.background(ctx, root, paused, always))
		var floor *nasFloorError
		switch {
		case prepared:
			c.heard(file, false, nil)
		case c.ends(ctx, root, err):
			l.hold(file)
			return false, err
		case errors.As(err, &floor):
			l.floor = floor
			c.heard(file, false, err)
			l.hold(file) // a smaller file may still fit
		case err != nil:
			c.refuse(file, err)
		default:
			l.hold(file) // it expired or changed, which next minute settles
		}
	}
}

func (c *ColdTier) saveOne(ctx context.Context, root *os.Root, file storedFile, paused func() bool, at speed) (prepared bool, err error) {
	src, info, err := file.open(c.hot.root)
	if err != nil {
		return false, sourceError{err}
	}
	if src == nil {
		c.copies.hotGone(file.key())
	} else {
		defer src.Close()
	}
	current, err := c.shared(root, file)
	if err != nil {
		return false, err
	}
	if src == nil {
		_, known := c.copies.cold(file.key())
		removed := false // by retention, which removes the share's copy last
		if file.wheel == "" {
			removed, _ = exists(c.hot.gonePath(file.SHA256))
		}
		if !known && !removed && current != nil && current.Size() == file.SizeBytes { // no scan has come to it
			c.copies.copied(file, coldCopy{info: current, ready: c.clock.Now().Add(coldMinAge), checked: c.copies.proven.has(file, current)})
		}
		return false, nil
	}
	return c.save(ctx, root, src, info, file, current, paused, at)
}

// shared looks up file's name on the share.
func (c *ColdTier) shared(root *os.Root, file storedFile) (fs.FileInfo, error) {
	info, err := root.Lstat(file.path())
	if missing(err) {
		return nil, nil
	}
	if err == nil && !info.Mode().IsRegular() {
		err = errors.New("not a regular file")
	}
	if err != nil {
		return nil, err
	}
	return info, nil
}

// samePlace is sameCopy while a copy is being published: an SMB share gives a
// file its own time then, after the client's.
func samePlace(a, b fs.FileInfo) bool { return os.SameFile(a, b) && a.Size() == b.Size() }

func sameCopy(a, b fs.FileInfo) bool {
	return samePlace(a, b) && a.Mode() == b.Mode() && a.ModTime().Equal(b.ModTime())
}

func (l *copyList) hold(file storedFile) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held = append(l.held, file)
}

// nextMissing picks the next file to copy: what an unfinished job would
// resume from, then new files, then the backlog.
func (c *ColdTier) nextMissing() (storedFile, bool) {
	l := &c.copies
	l.mu.Lock()
	refresh := l.landings
	l.landings = false
	l.mu.Unlock()
	if refresh {
		if live, err := c.index.LiveCheckpoints(); err != nil {
			log.Printf("queue: could not read live checkpoints, copying in order: %v", err)
		} else {
			urgent := make([]storedFile, len(live))
			for i, ref := range live {
				urgent[i] = blobFile(ref)
			}
			l.mu.Lock()
			l.urgent = urgent
			l.mu.Unlock()
		}
	}
	return l.next(func(f *fileCopies) bool {
		if !f.hot || f.tries >= 2 || f.cold != nil {
			return false
		}
		if c.hot.errands.has(f.file) {
			l.held = append(l.held, f.file) // in case that comes to nothing
			return false
		}
		return true
	}, &l.urgent, &l.fresh, &l.backlog)
}

// nextUnchecked picks a copy that was found rather than made here, one that
// has to be read back before a machine drops its own, or a wheel the queue's
// disk lacks: with no index row and no expiry, nothing else would bring it
// back.
func (c *ColdTier) nextUnchecked() (storedFile, bool) {
	l := &c.copies
	return l.next(func(f *fileCopies) bool {
		return f.cold != nil && (!f.cold.checked || f.reread || f.file.wheel != "" && !f.hot)
	}, &l.unchecked)
}

func (l *copyList) next(want func(*fileCopies) bool, lists ...*[]storedFile) (storedFile, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, list := range lists {
		for len(*list) > 0 {
			file := (*list)[0]
			*list = (*list)[1:]
			if f := l.files[file.key()]; f != nil && want(f) {
				return f.file, true
			}
		}
	}
	return storedFile{}, false
}

// readBack checks one file on the share, letting new files and local headroom
// go first between MiB reads or after flushing an already verified file.
func (c *ColdTier) readBack(ctx context.Context, root *os.Root, file storedFile, paused func() bool, reuseLegacyProof bool) error {
	at := c.background(ctx, root, paused, always)
	room := at.restCheck
	at.restCheck = func() error {
		if paused() {
			return interruption{errColdPaused}
		}
		if err := room(); err != nil {
			return interruption{err}
		}
		return nil
	}
	at.between = func() error {
		if paused() {
			return interruption{errColdPaused}
		}
		if _, err := c.copyMissing(ctx, root, paused, time.Time{}); err != nil {
			return interruption{err}
		}
		return nil
	}
	t := newTurn(ctx, c.clock, nil, at)
	defer t.end()
	_, err := c.readCopy(ctx, root, file, t, reuseLegacyProof)
	return err
}

// readCopy commits and verifies the share's copy. A scan can discover the
// final name before the writer has flushed the rename, or after it failed.
// Checks that do not authorize deletion can complete legacy proofs whose bytes already matched.
func (c *ColdTier) readCopy(ctx context.Context, root *os.Root, file storedFile, t *turn, reuseLegacyProof bool) (fs.FileInfo, error) {
	before, err := c.shared(root, file)
	if err == nil && before == nil {
		err = fs.ErrNotExist
	}
	if err == nil {
		err = ctx.Err()
	}
	reused := err == nil && t != nil && reuseLegacyProof && c.copies.proven.hasLegacy(file, before)
	if err == nil && reused {
		t.work(func() { err = c.flush(root, file.path()) })
		if err == nil {
			err = t.rest()
		}
	} else if err == nil {
		err = c.flush(root, file.path())
	}
	if err == nil && !reused {
		err = c.verify(root, file.path(), file.FileRef, ctx, t)
	}
	if err == nil {
		var after fs.FileInfo
		if after, err = c.shared(root, file); err == nil && (after == nil || !sameCopy(before, after)) {
			c.recheck(file, after, nil)
			return nil, errCopyChanged
		}
	}
	if err != nil {
		if errors.Is(err, ErrIntegrity) || !interrupted(ctx, err) {
			c.copies.distrust(file, before)
		}
		return nil, err
	}
	if reused {
		if !c.copies.proven.upgrade(file, before) {
			return nil, errCopyChanged // a concurrent check invalidated the legacy proof
		}
	} else {
		c.copies.proven.add(file, before)
	}
	c.copies.change(file.key(), func(f *fileCopies) {
		if f.cold != nil && sameCopy(f.cold.info, before) {
			checked := *f.cold // others may still read the record this replaces
			checked.checked = true
			if !reused {
				checked.read, f.reread = c.clock.Now(), false
			}
			f.cold, f.tries = &checked, 0
		}
	})
	return before, nil
}

var errCopyChanged = errors.New("the share's copy changed while it was read")

// Group cheap legacy flushes in one turn so each file doesn't trigger a
// separate routine demotion scan. Full readbacks still get one at a time.
func (c *ColdTier) checkCopies(ctx context.Context, root *os.Root, paused func() bool) (checked bool, err error) {
	l := &c.copies
	until := c.clock.Now().Add(time.Minute)
	if l.nextScan.Before(until) {
		until = l.nextScan
	}
	for !checked || c.clock.Now().Before(until) {
		file, found := c.nextUnchecked()
		if !found {
			return checked, nil
		}
		f := l.get(file.key())
		legacy := f.cold != nil && !f.reread && l.proven.hasLegacy(file, f.cold.info)
		if err := c.checkCopy(ctx, root, file, paused); err != nil {
			return true, err
		}
		checked = true
		if !legacy || !l.get(file.key()).coldGood() {
			break
		}
	}
	return checked, nil
}

// interruption is an error of the work let in, not of the file being read.
type interruption struct{ error }

func (e interruption) Unwrap() error { return e.error }

func interrupted(ctx context.Context, err error) bool {
	var other interruption
	return ctx.Err() != nil || errors.As(err, &other)
}

// checkCopy reads back a copy that doesn't count yet. A bad one is made
// again from the local file.
func (c *ColdTier) checkCopy(ctx context.Context, root *os.Root, file storedFile, paused func() bool) error {
	l := &c.copies
	l.report("checking", nil)
	err := c.readBack(ctx, root, file, paused, !l.get(file.key()).reread)
	switch {
	case err == nil:
		if file.wheel != "" && !l.get(file.key()).hot {
			c.returnWheel(ctx, root, file)
		}
	case interrupted(ctx, err):
		l.mu.Lock()
		l.unchecked = append(l.unchecked, file)
		l.mu.Unlock()
		return err
	case !missing(err) && c.ends(ctx, root, err):
		return err
	case !missing(err):
		log.Printf("queue: the share's copy of %s is bad: %v", file.key(), err)
	}
	return nil
}

// returnWheel puts a wheel the queue's disk lost back on it. Until that
// works it is read from the share.
func (c *ColdTier) returnWheel(ctx context.Context, root *os.Root, file storedFile) {
	src, err := root.Open(file.path())
	if err == nil {
		defer src.Close()
		err = c.hot.putProjectWheel(ctx, c.budget.reader(ctx, src), filepath.Join(c.hot.root, file.wheel), file.FileRef)
	}
	if errors.Is(err, ErrIntegrity) {
		c.copies.distrust(file, nil)
	}
	if err != nil {
		log.Printf("queue: could not bring %s back from the share yet: %v", file.wheel, err)
	}
}

// scan compares the index with the names and sizes on both disks. It reads
// no contents. A folder that can't be listed costs nothing but its listing:
// its files are looked up by name.
func (c *ColdTier) scan(ctx context.Context, root *os.Root, paused func() bool) error {
	l := &c.copies
	l.mu.Lock()
	l.touched = map[string]bool{}
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.touched = nil
		l.mu.Unlock()
	}()
	stop := func() error {
		if paused() {
			return errColdPaused
		}
		return ctx.Err()
	}
	cold, err := listFiles(root, stop)
	if err != nil {
		return err
	}
	hot := &fileList{}
	local, err := os.OpenRoot(c.hot.root)
	if err != nil {
		log.Printf("queue: could not list the local store for second copies: %v", err)
	} else {
		defer local.Close()
		if hot, err = listFiles(local, stop); err != nil {
			return err
		}
	}
	refs, err := c.index.OldestFiles() // after the share, so its new files have their rows
	if err != nil {
		return err // which files are the queue's is unknown
	}

	// Wheels have no rows. Those seen before still count while a folder
	// that held them can't be listed.
	wheels := map[string]storedFile{}
	l.mu.Lock()
	for key, f := range l.files {
		if f.file.wheel != "" && (local == nil || hot.partial || cold.partial) {
			wheels[key] = f.file
		}
	}
	l.mu.Unlock()
	for _, list := range []*fileList{cold, hot} {
		for key, info := range list.files {
			if strings.HasPrefix(key, wheelsFolder) {
				wheels[key] = wheelFile(key, info.Size())
			}
		}
	}
	files := make([]storedFile, 0, len(refs)+len(wheels))
	for _, ref := range refs {
		files = append(files, blobFile(ref))
	}
	files = slices.AppendSeq(files, maps.Values(wheels))

	ready := c.clock.Now().Add(coldMinAge)
	found := make(map[string]*fileCopies, len(files))
	for _, file := range files {
		if err := stop(); err != nil {
			return err
		}
		key := file.key()
		f := &fileCopies{file: file}
		here, there := hot.files[key], cold.files[key]
		delete(cold.files, key)
		if here == nil && file.wheel == "" {
			if gone, _ := exists(c.hot.gonePath(file.SHA256)); gone {
				continue // retention removed it, and its row goes when the sweep ends
			}
		}
		f.hot = here != nil && here.Size() == file.SizeBytes && !c.hot.bad(key)
		if here == nil && (local == nil || hot.partial) {
			src, _, err := file.open(c.hot.root)
			f.hot = (src != nil || err != nil) && !c.hot.bad(key)
			if src != nil {
				src.Close()
			}
		}
		if there == nil && cold.partial {
			there, _ = c.shared(root, file)
		}
		if there != nil && there.Size() == file.SizeBytes {
			f.cold = &coldCopy{info: there, ready: ready, checked: l.proven.has(file, there)}
		}
		found[key] = f
	}
	// A share that went away meanwhile looks empty.
	if err := c.checkVolume(root); err != nil {
		return fmt.Errorf("%w: %w", errShareGone, err)
	}

	l.mu.Lock()
	for key, f := range found {
		if was := l.files[key]; f.cold != nil && was != nil && was.cold != nil && sameCopy(was.cold.info, f.cold.info) {
			f.cold = was.cold
		}
	}
	for key := range l.touched { // the events since are newer than the listings
		delete(found, key)
		if f := l.files[key]; f != nil {
			f.tries = 0
			found[key] = f
		}
		delete(cold.files, key)
	}
	l.files = found
	l.backlog, l.held, l.unindexed, l.rowless = files, nil, nil, nil
	l.unchecked = slices.Clone(files)
	for key, info := range cold.files {
		if !strings.HasPrefix(key, wheelsFolder) {
			l.unindexed = append(l.unindexed, contract.FileRef{SHA256: key, SizeBytes: info.Size()})
		}
	}
	if l.refusals > loggedRefusals {
		log.Printf("queue: %d copies failed since the last comparison", l.refusals)
	}
	l.scanned, l.landings, l.refusals, l.partial = true, true, 0, local == nil || hot.partial || cold.partial
	if !l.partial {
		l.comparisonDue = c.clock.Now().Add(2 * scanEvery)
	}
	keep := maps.Collect(maps.All(cold.files)) // with those that still lack a row
	for key := range l.files {
		keep[key] = nil
	}
	l.mu.Unlock()
	l.proven.save(keep)
	return nil
}

// fileList is what one disk's folders hold, blobs by digest and wheels by
// path. partial means some folder or name in them could not be read.
type fileList struct {
	files   map[string]fs.FileInfo
	partial bool
}

// listFiles finds the files named by a digest one folder below the store's
// two. It clears copies a former driver left unfinished. The only errors it
// returns are stop's.
func listFiles(root *os.Root, stop func() error) (*fileList, error) {
	out := &fileList{files: map[string]fs.FileInfo{}}
	trouble := func(path string, err error) {
		if err != nil && !missing(err) {
			log.Printf("queue: could not list %s for second copies: %v", path, err)
			out.partial = true
		}
	}
	for _, dir := range []string{"blobs", wheelsFolder} {
		parents, err := readDir(root, dir)
		trouble(dir, err)
		for _, parent := range parents {
			if len(parent.Name()) != 2 && !validSHA(parent.Name()) {
				continue
			}
			if err := stop(); err != nil {
				return nil, err
			}
			folder := filepath.Join(dir, parent.Name())
			names, err := readDir(root, folder)
			trouble(folder, err)
			for _, name := range names {
				path := filepath.Join(folder, name.Name())
				if strings.HasPrefix(name.Name(), partialCopy) {
					// Someone may still be writing a young one.
					if info, err := root.Lstat(path); err == nil && time.Since(info.ModTime()) > scanEvery {
						trouble(path, root.Remove(path))
					}
				}
				if !validSHA(name.Name()) {
					continue
				}
				info, err := root.Lstat(path)
				trouble(path, err)
				if err != nil || !info.Mode().IsRegular() {
					continue
				}
				key := name.Name()
				if dir == wheelsFolder {
					key = path
				}
				out.files[key] = info
			}
		}
	}
	return out, nil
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
	return dir.ReadDir(-1) // with the names before an error
}

// provenCopies remembers across restarts which copies on the share held the
// right bytes, and which failed since: only reading such a copy back right
// makes it count, even one made anew. The record is on the queue's own disk,
// so a queue that lost its disk checks every copy again.
type provenCopies struct {
	path string

	mu     sync.Mutex
	seen   map[string]string // a stamp or failedCopy, by key; nil until read
	failed bool              // the record can't be written, which is logged once
}

const (
	provenName   = "file-store.checked"
	failedCopy   = "failed"
	flushedStamp = "flushed "
)

func stamp(info fs.FileInfo) string {
	return fmt.Sprintf("%d %d %o", info.Size(), info.ModTime().UnixNano(), info.Mode())
}

// get reads the record at its first use. The caller holds mu.
func (p *provenCopies) get(file storedFile) string {
	if p.seen == nil {
		p.seen = map[string]string{}
		data, err := os.ReadFile(p.path)
		if err != nil && !missing(err) {
			log.Printf("queue: checking every second copy again: %v", err)
		}
		for line := range strings.Lines(string(data)) {
			// A line cut short by a crash doesn't match any file.
			if key, stamp, ok := strings.Cut(strings.TrimSuffix(line, "\n"), " "); ok {
				p.seen[key] = stamp
			}
		}
	}
	return p.seen[file.key()]
}

func (p *provenCopies) has(file storedFile, info fs.FileInfo) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.get(file) == flushedStamp+stamp(info)
}

// Legacy stamps can still prove that the file's bytes were verified, but do
// not prove that its final name was flushed.
func (p *provenCopies) hasLegacy(file storedFile, info fs.FileInfo) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.get(file) == stamp(info)
}

func (p *provenCopies) upgrade(file storedFile, info fs.FileInfo) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	legacy := stamp(info)
	switch p.get(file) {
	case legacy:
		p.set(file, flushedStamp+legacy, false)
	case flushedStamp + legacy:
		// It was flushed and verified again concurrently.
	default:
		return false
	}
	return true
}

// knows reports whether some copy of file was read back right last.
func (p *provenCopies) knows(file storedFile) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	was := p.get(file)
	return was != "" && was != failedCopy
}

// made records a copy hashed as it was written. It doesn't count when an
// earlier one failed.
func (p *provenCopies) made(file storedFile, info fs.FileInfo) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.get(file) == failedCopy {
		return false
	}
	p.set(file, flushedStamp+stamp(info), false)
	return true
}

// add records a flushed copy with verified bytes. Losing the line costs a
// second check.
func (p *provenCopies) add(file storedFile, info fs.FileInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.set(file, flushedStamp+stamp(info), false)
}

// drop records that a copy failed, and returns once that is on disk. With
// no room for a line the whole record goes, which costs checking again.
func (p *provenCopies) drop(file storedFile) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.set(file, failedCopy, true) == nil {
		return
	}
	if err := errors.Join(unlink(p.path), localfs.SyncParent(p.path)); err != nil {
		log.Printf("queue: a restart may trust the damaged copy of %s: %v", file.key(), err)
	}
}

func (p *provenCopies) set(file storedFile, state string, durable bool) error {
	p.get(file)
	p.seen[file.key()] = state
	f, err := os.OpenFile(p.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err == nil {
		// The first newline ends a line cut short by a crash.
		_, err = fmt.Fprintf(f, "\n%s %s\n", file.key(), state)
		if err == nil && durable {
			err = errors.Join(f.Sync(), localfs.SyncParent(p.path))
		}
		err = errors.Join(err, f.Close())
	}
	p.wrote(err)
	return err
}

func (p *provenCopies) wrote(err error) {
	if err != nil && !p.failed {
		log.Printf("queue: could not record checked second copies, a restart will read them again: %v", err)
	}
	p.failed = err != nil
}

// save drops the lines of files that are gone.
func (p *provenCopies) save(keep map[string]fs.FileInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.get(storedFile{})
	var out bytes.Buffer
	for key, state := range p.seen {
		if _, ok := keep[key]; ok {
			fmt.Fprintf(&out, "%s %s\n", key, state)
		} else {
			delete(p.seen, key)
		}
	}
	p.wrote(writeAtomic(p.path, out.Bytes()))
}

// adoptNext gives one unindexed file on the share an index row. A database
// restored from a backup has no rows for files stored after it. With a row
// the file can be read and named again, and ordinary retention removes it.
func (c *ColdTier) adoptNext(ctx context.Context, root *os.Root, paused func() bool) error {
	l := &c.copies
	l.mu.Lock()
	ref := l.unindexed[0]
	l.unindexed = l.unindexed[1:]
	l.mu.Unlock()
	l.report("indexing", nil)
	err := c.adopt(ctx, root, ref, paused)
	if err == nil {
		return nil
	}
	ends := interrupted(ctx, err) || c.ends(ctx, root, err)
	l.mu.Lock()
	defer l.mu.Unlock()
	if ends {
		l.unindexed = append(l.unindexed, ref)
		return err
	}
	log.Printf("queue: file %s on the share has no index row yet: %v", ref.SHA256, err)
	l.rowless = append(l.rowless, ref)
	var index indexError
	if errors.As(err, &index) {
		l.indexBusy = true
	}
	return nil
}

// indexError is the index refusing a row, which it would do to the next
// file as well.
type indexError struct{ error }

func (e indexError) Unwrap() error { return e.error }

func (c *ColdTier) adopt(ctx context.Context, root *os.Root, ref contract.FileRef, paused func() bool) error {
	l := &c.copies
	file := blobFile(ref)
	info, err := c.shared(root, file)
	if err != nil || info == nil {
		return err
	}
	damaged := false
	if !l.proven.has(file, info) {
		err := c.readBack(ctx, root, file, paused, false)
		if missing(err) {
			return nil
		}
		damaged = errors.Is(err, ErrIntegrity)
		if err != nil && !damaged {
			return err
		}
	}
	if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
		return errors.New("it is being changed")
	}
	defer c.mutations.Delete(ref.SHA256)
	release, err := c.hot.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	defer release()
	after, err := c.shared(root, file)
	if err != nil || after == nil {
		return err
	}
	if !sameCopy(info, after) {
		return errors.New("it changed while it was read")
	}
	if _, indexed, err := c.index.IndexedFile(ref.SHA256); err != nil {
		return indexError{err}
	} else if indexed {
		return nil
	}
	if damaged {
		log.Printf("queue: removing damaged file %s from the share: no index row names it", ref.SHA256)
		return root.Remove(file.path())
	}
	if err := c.checkVolume(root); err != nil {
		return fmt.Errorf("%w: %w", errShareGone, err)
	}
	if err := unlink(c.hot.gonePath(ref.SHA256)); err != nil {
		return err
	}
	if c.hot.stored != nil {
		if err := c.hot.stored(ref); err != nil {
			return indexError{err}
		}
	}
	log.Printf("queue: indexed file %s (%d bytes) found on the share; retention removes it unless a job names it", ref.SHA256, ref.SizeBytes)
	l.copied(file, coldCopy{info: after, ready: c.clock.Now().Add(coldMinAge), checked: true})
	return nil
}

// Health counts the indexed files by how many durable copies they have.
// Two machines that keep a file for the queue count as its second copy.
func (c *ColdTier) Health() contract.FileCopiesHealth {
	l := &c.copies
	l.mu.Lock()
	out := contract.FileCopiesHealth{State: l.state, Reason: c.hot.ColdWait(), LastCopied: l.lastCopied}
	c.hot.errands.health(&out)
	var single []fileCopies
	counts := contract.FileCopyCounts{Files: len(l.files), Unindexed: len(l.unindexed) + len(l.rowless)}
	counts.Unreadable = c.hot.spoiled()
	for _, f := range l.files {
		if !f.hot || !f.coldGood() {
			single = append(single, *f)
		}
	}
	scanned := l.scanned
	overdue := !c.clock.Now().Before(l.comparisonDue)
	l.mu.Unlock()
	if overdue {
		switch out.State {
		case "", "starting", "ready":
			out.State = "waiting"
		}
		reason := "file copy comparison is overdue"
		if out.Reason != "" {
			reason += ", " + out.Reason
		}
		out.Reason = reason
	}
	if !scanned {
		if out.State == "" {
			out.State = "starting"
		}
		return out
	}
	for _, f := range single {
		var kept bool
		if f.file.wheel == "" {
			kept, _ = c.hot.index.elsewhere(f.file.SHA256, f.file.SizeBytes)
		}
		if kept && (f.hot || f.coldGood()) {
			continue
		}
		switch {
		case f.cold != nil && !f.cold.checked:
			counts.Unchecked++
		case f.hot:
			counts.QueueDiskOnly++
			counts.QueueDiskOnlyBytes += f.file.SizeBytes
		case f.coldGood():
			counts.NASOnly++
		case kept:
			counts.WorkerOnly++
		default:
			counts.NoCopy++
		}
	}
	counts.OneCopy = counts.QueueDiskOnly + counts.NASOnly + counts.Unchecked + counts.WorkerOnly
	out.Counts = &counts
	return out
}

// turn makes background copying and checking work at most half the time:
// after each MiB it rests as long as its reads and writes took, writeback
// included. A busy disk or share makes them slower and so the rests longer.
// Time spent waiting for the configured rate counts as rest.
type turn struct {
	ctx   context.Context
	clock contract.Clock
	speed

	src     *os.File // read through the page cache, when set
	start   time.Time
	busy    time.Duration
	bytes   int64
	read    int64
	restore func()
}

// speed is how fast one copy goes.
type speed struct {
	between   func() error  // other work to let in after each MiB
	restCheck func() error  // check for headroom during long pacing rests
	rests     func() bool   // false while uploads wait for the room this makes; nil for a copy a decision waits for
	moved     *atomic.Int64 // when bytes last moved, for whoever waits for them
}

// Only the driver can run a room check. Concurrent errands never enter it.
func (c *ColdTier) background(ctx context.Context, root *os.Root, paused func() bool, rests func() bool) speed {
	// After each minute of copying, spend up to that much time making
	// room under pressure, finishing the last file. No debt carries over.
	since := c.clock.Now()
	check := func() error {
		now := c.clock.Now()
		copied := now.Sub(since)
		if copied < time.Minute {
			return nil
		}
		_, err := c.makeRoom(ctx, root, paused, now.Add(copied), false)
		since = c.clock.Now()
		return err
	}
	return speed{rests: rests, between: check, restCheck: check}
}

func always() bool { return true }

func newTurn(ctx context.Context, clock contract.Clock, src *os.File, at speed) *turn {
	restore := func() {}
	if at.rests != nil {
		restore = localfs.BackgroundIO()
	}
	return &turn{ctx: ctx, clock: clock, speed: at, src: src, start: clock.Now(), restore: restore}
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

func (t turnReader) Read(p []byte) (n int, err error) {
	t.work(func() { n, err = t.r.Read(p) })
	return n, err
}

func (t turnWriter) Write(p []byte) (n int, err error) {
	t.work(func() { n, err = t.w.Write(p) })
	t.bytes += int64(n)
	if t.moved != nil {
		t.moved.Store(t.clock.Now().UnixNano())
	}
	if err != nil || t.bytes < mib {
		return n, err
	}
	return n, t.rest()
}

func (t *turn) work(do func()) {
	at := t.clock.Now()
	do()
	t.busy += t.clock.Now().Sub(at)
}

func (t *turn) rest() error {
	if t.src != nil {
		// A backlog must not push working files out of the page cache.
		dropCached(t.src, t.read, t.bytes)
	}
	t.read += t.bytes
	if t.rests != nil && t.rests() {
		until := t.start.Add(2 * t.busy)
		for {
			wait := until.Sub(t.clock.Now())
			if wait <= 0 {
				break
			}
			if t.restCheck != nil {
				// The copy has already yielded its disk turn. Let an overdue
				// room check run now, and recheck during a long wait.
				if err := t.restCheck(); err != nil {
					return err
				}
				wait = min(until.Sub(t.clock.Now()), time.Minute)
				if wait <= 0 {
					break
				}
			}
			select {
			case <-t.ctx.Done():
				return t.ctx.Err()
			case <-t.clock.After(wait):
			}
		}
	}
	if t.between != nil {
		if err := t.between(); err != nil {
			return err
		}
	}
	t.start, t.busy, t.bytes = t.clock.Now(), 0, 0
	return nil
}
