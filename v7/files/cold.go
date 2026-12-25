package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// ColdIndex is the queue's independent inventory. Oldest returns present
// index rows in ascending order of last use by a holder.
type ColdIndex interface {
	IndexedFile(sha string) (contract.FileRef, bool, error)
	OldestFiles() ([]contract.FileRef, error)
	// LiveCheckpoints are the files unfinished jobs would resume from.
	LiveCheckpoints() ([]contract.FileRef, error)
	// ReclaimPending reports an expired file whose removal is still owed.
	ReclaimPending(sha string) (bool, error)
}

// ColdTier keeps a second copy of every indexed file on the share, and
// drops the local one only when the local volume needs headroom. A pass
// only unlinks local bytes whose copy it verified after an earlier pass.
type ColdTier struct {
	expiryMu     sync.Mutex
	expiredCount int
	expiredBytes int64

	hot         *Store
	path, mount string
	floor       uint64
	index       ColdIndex
	clock       contract.Clock
	budget      *NASCopyBudget
	space       nasSpace
	mutations   sync.Map      // digests undergoing expiry or final demotion mutations
	reclaimed   chan struct{} // wake upload recovery when a hot name is freed
	restoring   atomic.Bool
	uploads     sync.Map // legacy digests awaiting handback
	copies      copyList
	open        func() (*os.Root, error)
	disk        func(*os.Root) (uint64, uint64, error)
	flush       func(*os.Root, string) error
	verify      func(*os.Root, string, contract.FileRef, context.Context, *turn) error
}

type coldCopy struct {
	info    fs.FileInfo
	ready   time.Time
	checked bool // its bytes had the right SHA-256
}

// WithColdTier attaches the configured secondary volume before serving.
func (s *Store) WithColdTier(path, mount string, floor uint64, index ColdIndex, clock contract.Clock, budget *NASCopyBudget) *ColdTier {
	c := &ColdTier{hot: s, path: path, mount: mount, floor: floor, index: index, clock: clock,
		budget: budget, reclaimed: make(chan struct{}, 1),
		disk: coldUsage, flush: flushColdFile}
	c.open = c.openVolume
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context, t *turn) error {
		budget := c.budget
		if t != nil && t.rests == nil {
			budget = nil // a decision waits for it
		}
		return verifyColdFile(ctx, root, path, ref, c.mount != "", budget, t)
	}
	c.copies.files, c.copies.wake, c.copies.asked.wake = map[string]*fileCopies{}, make(chan struct{}, 1), make(chan struct{}, 1)
	c.copies.asked.under = map[string]bool{}
	c.copies.proven.path = filepath.Join(s.root, provenName)
	s.cold = c
	s.index.mu.Lock()
	defer s.index.mu.Unlock()
	s.index.onShare = func(sha string, size int64) bool {
		c.copies.mu.Lock()
		defer c.copies.mu.Unlock()
		f := c.copies.files[blobFile(contract.FileRef{SHA256: sha, SizeBytes: size}).key()]
		return f != nil && f.coldGood()
	}
	return c
}

// Allow two storage configuration guard intervals and normal journal
// writeback before making a NAS copy the only one. A queue restart discards
// this evidence and starts the waiting period again.
const coldMinAge = 30 * time.Minute

var errColdPaused = errors.New("cold tier paused")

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

func syncDirectory(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (c *ColdTier) find(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	ref, ok, err := c.index.IndexedFile(sha)
	if !ok || err != nil || size >= 0 && ref.SizeBytes != size {
		return nil, nil, false, err
	}
	root, err := c.open()
	if err != nil {
		return nil, nil, false, unavailable()
	}
	defer root.Close()
	f, info, err := openColdBlob(root, sha, ref.SizeBytes)
	if f == nil && err == nil && c.restoring.Load() {
		// The former release marked an expired file before its row went.
		if gone, err := c.expiredMarker(root, sha); gone || err != nil {
			return nil, nil, gone, err
		}
	}
	if err != nil || f == nil {
		// The index says the queue accepted these bytes. Readers need
		// to distinguish a lost cold copy from an unknown digest.
		return nil, nil, false, unavailable()
	}
	return f, info, false, nil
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

func (c *ColdTier) expiredMarker(root *os.Root, sha string) (bool, error) {
	_, err := root.Lstat(blobPath("", sha) + ".expired")
	if missing(err) {
		return false, nil
	}
	return err == nil, err
}

// restoreReplacement checks the bytes behind an old cold marker. The
// caller owns the digest's cold mutation slot through settlement.
func (c *ColdTier) restoreReplacement(ctx context.Context, ref contract.FileRef) (bool, error) {
	root, err := c.open()
	if err != nil {
		return false, err
	}
	defer root.Close()
	path := blobPath("", ref.SHA256)
	_, err = c.readCopy(ctx, root, blobFile(ref), nil)
	if missing(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := root.Remove(path + ".expired"); err != nil && !missing(err) {
		return false, err
	}
	if err := syncDirectory(root, filepath.Dir(path)); err != nil {
		return false, err
	}
	return true, nil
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
	if c.restoring.Load() {
		go c.runUploadRestoration(ctx)
	}
	for range askedCopiers {
		go c.serveAsked(ctx, paused)
	}
	for ctx.Err() == nil {
		c.reportExpiry()
		again := false
		if paused() {
			c.copies.report("paused", nil)
		} else {
			var err error
			if again, err = c.pass(ctx, paused); err != nil && ctx.Err() == nil {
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

func (c *ColdTier) shortfall() (uint64, error) {
	free, total, err := c.hot.disk(c.hot.root)
	floor := c.hot.floor
	if floor == 0 {
		floor = Floor(total)
	}
	// Start at the worker cache's established headroom target so copies
	// can age before admission reaches the hard floor.
	target := max(min(total/5, 150*gib), floor+min(c.hot.Demand(), ^uint64(0)-floor))
	return target - min(target, free), err
}

// demote removes local files whose copies have aged, and copies more to age.
// A file that fails is set aside. An error means none can make room now.
func (c *ColdTier) demote(ctx context.Context, paused func() bool) (int, int64, error) {
	need, err := c.shortfall()
	if err != nil || need == 0 {
		return 0, 0, err
	}
	// No copy can graduate until its age check. If those already waiting
	// cover proactive headroom, defer another full index and mount walk.
	// Upload pressure always gets a fresh pass. This estimate can only
	// defer work, never authorize unlinking a local file.
	if c.hot.Demand() == 0 {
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
	refs, err := c.index.OldestFiles()
	if err != nil {
		return 0, 0, err
	}
	root, err := c.openShare()
	if err != nil {
		return 0, 0, err
	}
	defer root.Close()
	var count int
	var reclaimed int64
	var pending uint64
	for _, ref := range refs {
		if ctx.Err() != nil || paused() {
			break
		}
		if f := c.copies.get(ref.SHA256); f.bad || f.tries > 0 && (f.cold == nil || f.cold.checked) {
			continue // it failed: copying it again comes first, and removing it waits for the next scan
		}
		previous, _ := c.copies.cold(ref.SHA256)
		prepared, removed, err := c.demoteOne(ctx, root, ref, paused)
		if errors.Is(err, errColdPaused) {
			break
		}
		if c.ends(ctx, root, err) {
			return count, reclaimed, fmt.Errorf("blob %s: %w", ref.SHA256, err)
		}
		if err != nil && !errors.Is(err, ErrNoRoom) {
			c.copies.refuse(blobFile(ref), err)
			continue // the rest can still make room
		}
		if removed {
			select {
			case c.reclaimed <- struct{}{}:
			default:
			}
			count++
			reclaimed += ref.SizeBytes
		}
		// A large transfer can outlast the shortage that triggered it.
		copied, _ := c.copies.cold(ref.SHA256)
		if removed || prepared && previous.ready != copied.ready {
			need, err = c.shortfall()
			if err != nil {
				return count, reclaimed, err
			}
		}
		if prepared {
			pending += uint64(ref.SizeBytes)
		}
		if pending >= need {
			break
		}
	}
	return count, reclaimed, ctx.Err()
}

func (c *ColdTier) demoteOne(ctx context.Context, root *os.Root, ref contract.FileRef, paused func() bool) (prepared, removed bool, err error) {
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
	if c.restoring.Load() {
		// Keep a fresh hot copy authoritative over any legacy tombstone
		// while the cutover still consults the old expiry markers.
		if gone, err := c.expiredMarker(root, ref.SHA256); gone || err != nil {
			return false, false, err
		}
	}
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
		if err == nil {
			_, err = c.readCopy(ctx, root, file, nil)
		} else if ctx.Err() == nil {
			c.copies.distrust(file, current)
		}
		if err == nil {
			if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
				return false, false, nil
			}
			defer c.mutations.Delete(ref.SHA256)
			// Recheck the namespace after reading through the fresh handle.
			after, err := root.Lstat(path)
			if err != nil || !sameCopy(current, after) {
				c.copies.coldGone(ref.SHA256)
				return false, false, err
			}
			if err := c.checkVolume(root); err != nil {
				return false, false, err
			}
			removed, err := c.hot.unlinkVerified(ctx, ref, info, paused)
			return false, removed, err
		}
		if c.ends(ctx, root, err) {
			return false, false, err
		}
		current = nil // the share works and this copy doesn't: make it again
	}

	c.copies.coldGone(ref.SHA256)
	prepared, err = c.save(ctx, root, src, info, file, current, paused, func() bool { return c.hot.Demand() == 0 })
	return prepared, false, err
}

// save makes the share hold file and starts the copy's age. A copy made here
// was hashed as it was written. One already there under the final name may
// have gone bad since, so it doesn't count until it has been read back, and
// neither does the replacement of one that failed.
func (c *ColdTier) save(ctx context.Context, root *os.Root, src *os.File, info fs.FileInfo, file storedFile, current fs.FileInfo, paused, rests func() bool) (bool, error) {
	if rotten := c.copies.get(file.key()).rotten; rotten != nil && current != nil && sameCopy(rotten, current) {
		current = nil
	}
	made := current == nil || current.Size() != file.SizeBytes
	if made {
		var err error
		current, err = c.copy(ctx, root, src, info, file, paused, rests)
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
	if !sameCopy(current, after) {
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

func (c *ColdTier) copy(ctx context.Context, root *os.Root, src *os.File, original fs.FileInfo, file storedFile, paused, rests func() bool) (fs.FileInfo, error) {
	if err := c.checkVolume(root); err != nil {
		return nil, err
	}
	// The unfinished copy stays in the file's own folder, so no folder can
	// fail more files than it holds. Its name is this copy's alone: others may
	// be copying the same file, in this queue or in one it took over from.
	path := file.path()
	tmp, budget := filepath.Join(filepath.Dir(path), partialCopy+"."+randomName()), c.budget
	if rests == nil {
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
	turn := newTurn(ctx, c.clock, src, rests)
	defer turn.end()
	if rests == nil {
		turn.moved = &c.copies.asked.moved
	}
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
	if !os.SameFile(hashed, written) || written.Size() != file.SizeBytes {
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
	if err == nil && (published == nil || !sameCopy(written, published)) {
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

func (s *Store) unlinkVerified(ctx context.Context, ref contract.FileRef, original fs.FileInfo, paused func() bool) (bool, error) {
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
