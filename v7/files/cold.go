package files

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// ColdIndex is the queue's independent inventory. Oldest returns present
// index rows in ascending order of last use by a holder.
type ColdIndex interface {
	IndexedFile(sha string) (contract.FileRef, bool, error)
	OldestFiles() ([]contract.FileRef, error)
	FileLastUse(sha string) (time.Time, bool, error)
	FileIdle(sha string, before time.Time) (bool, error)
	// LiveCheckpoints are the files unfinished jobs would resume from.
	LiveCheckpoints() ([]contract.FileRef, error)
	// HeldFiles reports the working set to skip in routine demotion.
	HeldFiles() map[string]bool
	StoreProductionActive() bool
}

// ColdTier keeps a second copy of every indexed file on the share, and
// drops local copies that are idle or needed for headroom. A pass only
// unlinks local bytes whose copy it verified after an earlier pass.
type ColdTier struct {
	// WorkerTarget returns the free bytes a waiting job needs on this volume.
	// Set before Run. This never changes the pace of copying to the share.
	WorkerTarget func() uint64

	expiryMu     sync.Mutex
	expiredCount int
	expiredBytes int64

	hot         *Store
	path, mount string
	floor       uint64
	index       ColdIndex
	clock       contract.Clock
	budget      *NASCopyBudget
	visitors    func() (map[string]bool, error) // nil where every file may stay
	space       nasSpace
	mutations   sync.Map // digests undergoing expiry or final demotion mutations
	copies      copyList
	open        func() (*os.Root, error)
	disk        func(*os.Root) (uint64, uint64, error)
	flush       func(*os.Root, string) error
	verify      func(*os.Root, string, contract.FileRef, context.Context, *turn) error
}

type coldCopy struct {
	info    fs.FileInfo
	ready   time.Time
	checked bool      // its bytes had the right SHA-256
	read    time.Time // when it was last seen by reading it back, since the queue started
}

// WithColdTier attaches the configured secondary volume before serving.
func (s *Store) WithColdTier(path, mount string, floor uint64, index ColdIndex, clock contract.Clock, budget *NASCopyBudget) *ColdTier {
	c := &ColdTier{hot: s, path: path, mount: mount, floor: floor, index: index, clock: clock,
		budget: budget, disk: coldUsage, flush: flushColdFile}
	c.open = c.openVolume
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
		budget := c.budget
		if t != nil && t.rests == nil {
			budget = nil // a decision waits for it
		}
		return verifyColdFile(ctx, root, path, ref, c.mount != "", budget, t)
	}
	c.copies.files, c.copies.wake = map[string]*fileCopies{}, make(chan struct{}, 1)
	c.copies.comparisonDue = clock.Now().Add(2 * scanEvery)
	c.copies.proven.path = filepath.Join(s.root, provenName)
	s.cold = c
	s.index.mu.Lock()
	defer s.index.mu.Unlock()
	s.index.now = clock.Now
	s.index.onShare = func(sha string, only bool) (good, there bool) {
		if only {
			now := clock.Now()
			return c.copies.readBack(sha, later(now.Add(-readAgain), s.errands.failedAt(now)))
		}
		file := c.copies.get(sha)
		_, changing := c.mutations.Load(sha)
		return file.hot && file.coldGood() && !changing, file.cold != nil
	}
	return c
}

// Allow two storage configuration guard intervals and normal journal
// writeback before making a NAS copy the only one. A queue restart discards
// this evidence and starts the waiting period again.
const coldMinAge = 30 * time.Minute

var errColdPaused = errors.New("cold tier paused")
var errColdPressure = errors.New("local pressure interrupted routine cleanup")

// An os.Root keeps operations on the checked share even if it is detached.
// Opening an unmounted directory is harmless, and checkVolume rejects it.
func (c *ColdTier) openVolume() (*os.Root, error) {
	root, err := os.OpenRoot(c.path)
	if err != nil {
		return nil, err
	}
	if err := c.checkVolume(root); err != nil {
		root.Close()
		return nil, err
	}
	return root, nil
}

func (c *ColdTier) checkVolume(root *os.Root) error {
	return checkVolume(root, c.path, c.mount)
}

func checkVolume(root *os.Root, path, mountPath string) error {
	opened, err := root.Stat(".")
	if err != nil {
		return err
	}
	if mountPath != "" {
		parent, err := localfs.Device(filepath.Dir(mountPath))
		if err != nil {
			return err
		}
		mount, err := localfs.Device(mountPath)
		if err != nil || mount == parent {
			return unavailable()
		}
		dir, err := root.Open(".")
		if err != nil {
			return err
		}
		dest, err := localfs.FileDevice(dir)
		dir.Close()
		if err != nil || dest != mount {
			return unavailable()
		}
	}
	current, err := os.Stat(path)
	if err != nil || !os.SameFile(opened, current) {
		return unavailable()
	}
	return nil
}

func (c *ColdTier) find(sha string, size int64) (*os.File, os.FileInfo, error) {
	ref, ok, err := c.index.IndexedFile(sha)
	if !ok || err != nil || size >= 0 && ref.SizeBytes != size {
		return nil, nil, err
	}
	root, err := c.open()
	if err != nil {
		return nil, nil, unavailable()
	}
	defer root.Close()
	f, info, err := openColdBlob(root, sha, ref.SizeBytes)
	if err != nil || f == nil {
		// The index says the queue accepted these bytes. Readers need
		// to distinguish a lost cold copy from an unknown digest.
		return nil, nil, unavailable()
	}
	if rotten := c.copies.get(sha).rotten; rotten != nil && sameCopy(rotten, info) {
		f.Close()
		return nil, nil, unavailable()
	}
	return f, info, nil
}

// rejectColdCopy also handles a bad replacement of a previously checked
// copy. Confirm that the failed inode is still at the share's name.
func (c *ColdTier) rejectColdCopy(file storedFile, failed fs.FileInfo) {
	root, err := c.openShare()
	if err != nil {
		return
	}
	defer root.Close()
	if current, err := c.shared(root, file); err == nil && current != nil && sameCopy(failed, current) {
		c.recheck(file, current, nil)
	}
}

func openColdBlob(root *os.Root, sha string, size int64) (*os.File, os.FileInfo, error) {
	f, err := root.Open(blobPath("", sha))
	if missing(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	f, info, _, err := checkedBlob(f, size)
	return f, info, err
}

// Read both counters together so concurrent unlinks stay in one report.
func (c *ColdTier) takeExpiry() (int, int64) {
	c.expiryMu.Lock()
	defer c.expiryMu.Unlock()
	count, bytes := c.expiredCount, c.expiredBytes
	c.expiredCount, c.expiredBytes = 0, 0
	return count, bytes
}

func (c *ColdTier) reportExpiry() {
	if count, bytes := c.takeExpiry(); count > 0 {
		log.Printf("queue: cold tier unlinked %d expired blobs (%d referenced bytes)", count, bytes)
	}
}

// Run drives the tier independently of queue state, expiry, and uploads.
func (c *ColdTier) Run(ctx context.Context, paused func() bool) {
	defer c.reportExpiry()
	for range errandRunners {
		go c.runErrands(ctx, paused)
	}
	for ctx.Err() == nil {
		c.reportExpiry()
		again := false
		if paused() {
			c.copies.report("paused", nil)
		} else {
			var err error
			again, err = c.pass(ctx, paused)
			if err != nil && ctx.Err() == nil {
				c.heard(storedFile{}, true, err)
				c.copies.report("waiting", err)
				log.Printf("queue: cold tier deferred: %v", err)
				again = false
			}
		}
		if again {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-c.copies.wake:
		case <-c.clock.After(time.Minute):
		}
	}
}

// Only count already verified, aged copies towards a job. Ordinary replication
// continues independently, including when there are not yet enough copies.
func (c *ColdTier) workerTarget() uint64 {
	if c.WorkerTarget == nil {
		return 0
	}
	target := c.WorkerTarget()
	if target == 0 {
		return 0
	}
	free, _, err := c.hot.disk(c.hot.root)
	if err != nil || free >= target {
		return 0
	}
	now := c.clock.Now()
	for copy := range c.copies.doubled() {
		if copy.checked && !now.Before(copy.ready) {
			free = contract.AddBytes(free, uint64(copy.info.Size()))
			if free >= target {
				return target
			}
		}
	}
	return 0
}

func (c *ColdTier) shortfall(worker uint64) (uint64, error) {
	// A later plan can withdraw or reduce this request. A larger one
	// must first show that enough verified copies have aged.
	if worker != 0 {
		worker = min(worker, c.WorkerTarget())
	}
	return c.hot.shortfall(worker)
}

// Visited says which files may not stay on this machine, which only helps the
// queue out: each goes once its copy on the share has aged. Call it before Run.
func (c *ColdTier) Visited(by func() (map[string]bool, error)) { c.visitors = by }

// visiting lists those that are here now.
func (c *ColdTier) visiting() (map[string]bool, error) {
	if c.visitors == nil {
		return nil, nil
	}
	all, err := c.visitors()
	maps.DeleteFunc(all, func(sha string, _ bool) bool { return !c.copies.get(sha).hot })
	return all, err
}

// demote handles existing pressure first. Between copies it can drop idle
// files with checked, aged copies.
func (c *ColdTier) demote(ctx context.Context, paused func() bool, until time.Time, allowRoutine bool) (int, int64, error) {
	worker := c.workerTarget()
	shortfall := func() (uint64, error) { return c.shortfall(worker) }
	need, err := shortfall()
	if err != nil {
		return 0, 0, err
	}
	leave, err := c.visiting()
	if err != nil {
		return 0, 0, err
	}
	routine := need == 0 && len(leave) == 0 && allowRoutine && !c.index.StoreProductionActive()
	if !routine && need == 0 && len(leave) == 0 {
		return 0, 0, nil
	}
	// No copy can graduate until its age check. If those already waiting
	// cover proactive headroom, defer another full index and mount walk.
	// Upload pressure always gets a fresh pass. This estimate can only
	// defer work, never authorize unlinking a local file.
	if !routine && c.hot.Demand() == 0 && len(leave) == 0 {
		now := c.clock.Now()
		var aging uint64
		for copy := range c.copies.doubled() {
			if !now.Before(copy.ready) {
				aging = 0
				break
			}
			aging += uint64(copy.info.Size())
		}
		if aging >= need {
			return 0, 0, ctx.Err()
		}
	}
	// A disk gone read-only keeps every file. Learn that before reading
	// whole copies back.
	if err := localfs.Writable(filepath.Join(c.hot.root, "blobs")); err != nil && !missing(err) {
		return 0, 0, err
	}
	var refs []contract.FileRef
	var idleBefore time.Time
	if routine {
		now := c.clock.Now()
		idleBefore = now.Add(-coldMinAge)
		refs, err = c.routineCandidates(now, idleBefore)
	} else {
		refs, err = c.index.OldestFiles()
	}
	if err != nil {
		return 0, 0, err
	}
	if routine && len(refs) == 0 {
		return 0, 0, ctx.Err()
	}
	root, err := c.openShare()
	if err != nil {
		return 0, 0, err
	}
	defer root.Close()
	// During a routine read, only check whether we should stop. In
	// particular, a pressure pass cannot run until the local file closes.
	var checkPressure func() error
	if routine {
		var next time.Time
		var demand uint64
		checkPressure = func() error {
			if paused() {
				return errColdPaused
			}
			production := c.index.StoreProductionActive()
			now, current := c.clock.Now(), c.hot.Demand()
			if !production && now.Before(next) && current == demand {
				return nil
			}
			next, demand = now.Add(time.Second), current
			need, err := c.shortfall(c.workerTarget())
			if err == nil && need > 0 {
				return errColdPressure
			}
			if err == nil && production {
				return errColdPaused
			}
			return err
		}
	}
	timed := !until.IsZero()
	readyOnly := routine || timed
	var count int
	var reclaimed int64
	var pending uint64
	tried := false
	for _, ref := range refs {
		if ctx.Err() != nil || paused() || timed && tried && !c.clock.Now().Before(until) {
			break
		}
		if !routine && pending >= need && !leave[ref.SHA256] {
			continue
		}
		f := c.copies.get(ref.SHA256)
		if c.hot.bad(ref.SHA256) || f.tries > 0 && (f.cold == nil || f.cold.checked) {
			continue // it failed: copying it again comes first, and removing it waits for the next scan
		}
		if readyOnly {
			if !f.hot || f.cold == nil || c.clock.Now().Before(f.cold.ready) {
				continue
			}
			if routine && !f.cold.checked {
				continue
			}
			if _, busy := c.mutations.Load(ref.SHA256); busy {
				continue // checked again after reading, before unlinking
			}
		}
		previous, _ := c.copies.cold(ref.SHA256)
		tried = true
		prepared, removed, err := c.demoteOne(ctx, root, ref, paused, checkPressure, shortfall, leave[ref.SHA256], readyOnly, idleBefore)
		if errors.Is(err, errColdPaused) {
			break
		}
		if err != nil && (interrupted(ctx, err) || c.ends(ctx, root, err)) {
			return count, reclaimed, fmt.Errorf("blob %s: %w", ref.SHA256, err)
		}
		if err != nil && !errors.Is(err, ErrNoRoom) {
			c.refuse(blobFile(ref), err)
			continue // the rest can still make room
		}
		if removed {
			count++
			reclaimed += ref.SizeBytes
		}
		// A large transfer can outlast the shortage that triggered it.
		copied, _ := c.copies.cold(ref.SHA256)
		if !routine && (removed || prepared && previous.ready != copied.ready) {
			need, err = shortfall()
			if err != nil {
				return count, reclaimed, err
			}
		}
		if prepared {
			pending += uint64(ref.SizeBytes)
		}
		if !routine && pending >= need && len(leave) == 0 {
			break
		}
	}
	return count, reclaimed, ctx.Err()
}

// routineCandidates starts with already checked duplicates. No queue lookup
// is needed until a copy can actually leave the local store.
func (c *ColdTier) routineCandidates(now, before time.Time) ([]contract.FileRef, error) {
	var refs []contract.FileRef
	c.copies.mu.Lock()
	for _, f := range c.copies.files {
		if f.file.wheel == "" && f.hot && f.coldGood() && !now.Before(f.cold.ready) {
			refs = append(refs, f.file.FileRef)
		}
	}
	c.copies.mu.Unlock()
	if len(refs) == 0 {
		return nil, nil
	}
	held := c.index.HeldFiles()
	lastUse := make(map[string]time.Time)
	ready := refs[:0]
	for _, ref := range refs {
		if held[ref.SHA256] {
			continue
		}
		seen, found, err := c.index.FileLastUse(ref.SHA256)
		if err != nil {
			return nil, err
		}
		if found && !seen.After(before) {
			ready = append(ready, ref)
			lastUse[ref.SHA256] = seen
		}
	}
	slices.SortFunc(ready, func(a, b contract.FileRef) int {
		return cmp.Or(cmp.Compare(b.SizeBytes, a.SizeBytes),
			lastUse[a.SHA256].Compare(lastUse[b.SHA256]), cmp.Compare(a.SHA256, b.SHA256))
	})
	return ready, nil
}

func (c *ColdTier) demoteOne(ctx context.Context, root *os.Root, ref contract.FileRef, paused func() bool, checkPressure func() error, shortfall func() (uint64, error), visiting, readyOnly bool, idleBefore time.Time) (prepared, removed bool, err error) {
	if checkPressure != nil {
		if err := checkPressure(); err != nil {
			return false, false, interruption{err}
		}
	}
	if !validRef(ref) {
		return false, false, sourceError{ErrIntegrity}
	}
	file := blobFile(ref)
	src, info, err := file.open(c.hot.root)
	if err != nil {
		return false, false, sourceError{err}
	}
	if src == nil {
		c.copies.hotGone(ref.SHA256)
		return false, false, nil
	}
	defer src.Close()
	path := file.path()
	current, err := c.shared(root, file)
	if err != nil {
		return false, false, err
	}
	previous, known := c.copies.cold(ref.SHA256)
	if current != nil && known && sameCopy(previous.info, current) {
		if c.clock.Now().Before(previous.ready) {
			return true, false, nil
		}
		if err := localfs.Writable(filepath.Dir(src.Name())); err != nil {
			return false, false, err
		}
		err := c.flush(root, path)
		switch {
		case err == nil && checkPressure == nil:
			_, err = c.readCopy(ctx, root, file, nil)
		case err == nil:
			between := func() error {
				if err := checkPressure(); err != nil {
					return interruption{err}
				}
				return nil
			}
			at := speed{rests: always, between: between, restCheck: between}
			t := newTurn(ctx, c.clock, nil, at)
			_, err = c.readCopy(ctx, root, file, t)
			t.end()
		case ctx.Err() == nil:
			c.copies.distrust(file, current)
		}
		if err == nil {
			if checkPressure != nil {
				if err := checkPressure(); err != nil {
					return false, false, interruption{err}
				}
			}
			if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
				return false, false, nil
			}
			defer c.mutations.Delete(ref.SHA256)
			if !visiting && idleBefore.IsZero() {
				remaining, err := shortfall()
				if err != nil {
					return false, false, err
				}
				if remaining == 0 {
					return false, false, errColdPaused
				}
			}
			// Check the mount and the name after the disk queries so a
			// replacement during those queries cannot authorize removal.
			if err := c.checkVolume(root); err != nil {
				return false, false, err
			}
			after, err := root.Lstat(path)
			if err != nil || !sameCopy(current, after) {
				c.recheck(file, after, err)
				return false, false, err
			}
			latest, known := c.copies.cold(ref.SHA256)
			if !known || !latest.checked || c.clock.Now().Before(latest.ready) || !sameCopy(latest.info, after) {
				return false, false, nil
			}
			removed, err := c.hot.unlinkVerified(ctx, ref, info, paused, idleBefore, visiting)
			return false, removed, err
		}
		if interrupted(ctx, err) || c.ends(ctx, root, err) {
			return false, false, err
		}
		if readyOnly {
			return false, false, nil // the failed check queued a repair or recheck
		}
		current = nil // the share works and this copy doesn't: make it again
	}

	if readyOnly {
		// Leave repairs to the outer loop. Never start a nested copy.
		c.recheck(file, current, nil)
		return false, false, nil
	}
	c.copies.coldGone(ref.SHA256)
	at := c.background(ctx, root, paused, func() bool { return c.hot.Demand() == 0 })
	prepared, err = c.save(ctx, root, src, info, file, current, paused, at)
	return prepared, false, err
}

// save makes the share hold file and starts the copy's age. A copy made here
// was hashed as it was written. One already there under the final name may
// have gone bad since, so it doesn't count until it has been read back, and
// neither does the replacement of one that failed.
func (c *ColdTier) save(ctx context.Context, root *os.Root, src *os.File, info fs.FileInfo, file storedFile, current fs.FileInfo, paused func() bool, at speed) (bool, error) {
	if rotten := c.copies.get(file.key()).rotten; rotten != nil && current != nil && sameCopy(rotten, current) {
		current = nil
	}
	made := current == nil || current.Size() != file.SizeBytes
	if made {
		var err error
		current, err = c.copy(ctx, root, src, info, file, paused, at)
		if err != nil || current == nil {
			return false, err
		}
	}
	if _, busy := c.mutations.LoadOrStore(file.key(), struct{}{}); busy {
		return false, nil // it is being removed
	}
	defer c.mutations.Delete(file.key())
	// The rename reaches the share's journal with this flush.
	if err := c.flush(root, file.path()); err != nil {
		return false, err
	}
	after, err := c.shared(root, file)
	if err != nil || after == nil {
		return false, err
	}
	if !samePlace(current, after) {
		return false, errCopyChanged
	}
	var checked bool
	if made {
		c.copies.mu.Lock()
		c.copies.lastCopied = c.clock.Now()
		c.copies.mu.Unlock()
		checked = c.copies.proven.made(file, after)
	} else {
		checked = c.copies.proven.has(file, after)
	}
	c.copies.copied(file, coldCopy{info: after, ready: c.clock.Now().Add(coldMinAge), checked: checked})
	return true, nil
}

func (c *ColdTier) copy(ctx context.Context, root *os.Root, src *os.File, original fs.FileInfo, file storedFile, paused func() bool, at speed) (fs.FileInfo, error) {
	if err := c.checkVolume(root); err != nil {
		return nil, err
	}
	// The unfinished copy stays in the file's own folder, so no folder can
	// fail more files than it holds. Its name is this copy's alone: others may
	// be copying the same file, in this queue or in one it took over from.
	path := file.path()
	tmp, budget := filepath.Join(filepath.Dir(path), partialCopy+"."+randomName()), c.budget
	if at.rests == nil {
		budget = nil
	}
	release, err := c.space.reserve(uint64(file.SizeBytes), c.floor, func() (uint64, uint64, error) {
		return c.disk(root)
	})
	if err != nil {
		return nil, err
	}
	defer release()
	if err := root.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	defer root.Remove(tmp)
	h := sha256.New()
	turn := newTurn(ctx, c.clock, src, at)
	defer turn.end()
	// Draining keeps the share's own pace in what the turn measures.
	n, err := io.Copy(turn.writer(io.MultiWriter(drainingFile{newDrain(f, 0)}, h)), budget.reader(ctx, turn.reader(coldSource{src, paused})))
	if err == nil && (n != file.SizeBytes || hex.EncodeToString(h.Sum(nil)) != file.SHA256) {
		err = sourceError{ErrIntegrity}
	}
	if err == nil {
		turn.work(func() { err = f.Sync() })
	}
	if err == nil {
		err = turn.rest()
	}
	var hashed fs.FileInfo
	if err == nil {
		hashed, err = f.Stat()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	written, err := root.Lstat(tmp)
	if err != nil {
		return nil, err
	}
	if !samePlace(hashed, written) || written.Size() != file.SizeBytes {
		return nil, errCopyChanged
	}
	if _, busy := c.mutations.LoadOrStore(file.key(), struct{}{}); busy {
		return nil, nil
	}
	defer c.mutations.Delete(file.key())
	if paused() {
		return nil, errColdPaused
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Retention can expire the source while we read its open descriptor.
	// Publish only while the same hot inode and the checked share remain.
	hot, current, err := file.open(c.hot.root)
	if err != nil {
		return nil, sourceError{err}
	}
	if hot == nil {
		return nil, nil
	}
	hot.Close()
	if !os.SameFile(original, current) {
		return nil, nil
	}
	if err := c.checkVolume(root); err != nil {
		return nil, err
	}
	if err := root.Rename(tmp, path); err != nil {
		return nil, err
	}
	published, err := c.shared(root, file)
	if err == nil && (published == nil || !samePlace(written, published)) {
		return nil, errCopyChanged // only the bytes hashed above are known to be right
	}
	return published, err
}

type coldSource struct {
	io.Reader
	paused func() bool
}

func (r coldSource) Read(p []byte) (int, error) {
	if r.paused() {
		return 0, errColdPaused
	}
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		err = sourceError{err}
	}
	return n, err
}

const partialCopy = "cold-tier.partial"

// sourceError is a local file the queue's own disk can't read.
type sourceError struct{ error }

func (e sourceError) Unwrap() error { return e.error }

// Samba must honor SMB FLUSH. On the supported ext4 share, flushing the
// final inode after the waiting period commits its data and journal. The
// verify step uses a separate handle and bypasses the CIFS client cache.
func flushColdFile(root *os.Root, path string) error {
	f, err := root.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (s *Store) unlinkVerified(ctx context.Context, ref contract.FileRef, original fs.FileInfo, paused func() bool, idleBefore time.Time, visiting bool) (bool, error) {
	lock := s.placement(ref.SHA256)
	lock.Lock()
	defer lock.Unlock()
	if ctx.Err() != nil || paused() {
		return false, ctx.Err()
	}
	f, current, _, err := openBlob(s.root, ref.SHA256, ref.SizeBytes)
	if err != nil {
		return false, sourceError{err}
	}
	if f == nil {
		return false, nil
	}
	defer f.Close()
	if !os.SameFile(original, current) {
		return false, nil
	}
	if s.locallyHeld(ref.SHA256, visiting || !idleBefore.IsZero()) {
		return false, nil
	}
	if !idleBefore.IsZero() {
		ok, err := s.cold.index.FileIdle(ref.SHA256, idleBefore)
		if !ok || err != nil {
			return false, err
		}
	}
	if err := os.Remove(f.Name()); err != nil {
		return false, err
	}
	s.index.removed(ref.SHA256, false)
	s.cold.copies.hotGone(ref.SHA256)
	return true, localfs.SyncParent(f.Name())
}

func (c *ColdTier) expire(ctx context.Context, ref contract.FileRef) error {
	if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
		return unavailable()
	}
	defer c.mutations.Delete(ref.SHA256)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	release, err := c.hot.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	err = c.hot.expireLocal(ref)
	release()
	if err != nil {
		return err
	}
	// Also after the share's own file goes: the driver may see it meanwhile.
	c.copies.expired(ref.SHA256)
	defer c.copies.expired(ref.SHA256)
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := c.open()
	if err != nil {
		return err
	}
	defer root.Close()
	path := blobPath("", ref.SHA256)
	if err := root.Remove(path); err != nil {
		if missing(err) {
			return nil
		}
		return err
	}
	c.expiryMu.Lock()
	c.expiredCount++
	c.expiredBytes += ref.SizeBytes
	c.expiryMu.Unlock()
	return nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// Keep stores a small file beside the blobs, whole or not at all.
func (c *ColdTier) Keep(name string, data []byte) error {
	root, err := c.openShare()
	if err != nil {
		return err
	}
	defer root.Close()
	if have, err := root.ReadFile(name); err == nil && bytes.Equal(have, data) {
		return nil
	}
	tmp := name + "." + randomName()
	defer root.Remove(tmp)
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Sync(), f.Close()); err == nil {
		err = root.Rename(tmp, name)
	}
	return err
}
