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
	verify      func(*os.Root, string, contract.FileRef, context.Context) error
}

type coldCopy struct {
	info  fs.FileInfo
	ready time.Time
}

// WithColdTier attaches the configured secondary volume before serving.
func (s *Store) WithColdTier(path, mount string, floor uint64, index ColdIndex, clock contract.Clock, budget *NASCopyBudget) *ColdTier {
	c := &ColdTier{hot: s, path: path, mount: mount, floor: floor, index: index, clock: clock,
		budget: budget, reclaimed: make(chan struct{}, 1),
		disk: coldUsage, flush: flushColdFile}
	c.open = c.openVolume
	c.verify = func(root *os.Root, path string, ref contract.FileRef, ctx context.Context) error {
		return verifyColdFile(ctx, root, path, ref, c.mount != "", c.budget)
	}
	c.copies.files, c.copies.wake = map[string]*fileCopies{}, make(chan struct{}, 1)
	s.cold = c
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
	f, info, gone, err := openColdBlob(root, sha, ref.SizeBytes, c.restoring.Load())
	if err != nil || f == nil && !gone {
		// The index says the queue accepted these bytes. Readers need
		// to distinguish a lost cold copy from an unknown digest.
		return nil, nil, false, unavailable()
	}
	return f, info, gone, nil
}

func openColdBlob(root *os.Root, sha string, size int64, checkExpiry bool) (*os.File, os.FileInfo, bool, error) {
	path := blobPath("", sha)
	if checkExpiry {
		if _, err := root.Lstat(path + ".expired"); err == nil {
			return nil, nil, true, nil
		} else if !missing(err) {
			return nil, nil, false, err
		}
	}
	f, err := root.Open(path)
	if missing(err) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != size {
		f.Close()
		return nil, nil, false, err
	}
	return f, info, false, nil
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
	err = c.verify(root, path, ref, ctx)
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
	refs, err := c.index.OldestFiles()
	if err != nil {
		return 0, 0, err
	}
	root, err := c.open()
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
		previous, _ := c.copies.cold(ref.SHA256)
		prepared, removed, err := c.demoteOne(ctx, root, ref, paused)
		if errors.Is(err, errColdPaused) {
			break
		}
		if c.copies.unreadable(ref, err) {
			continue // the rest can still make room
		}
		if err != nil && !errors.Is(err, ErrNoRoom) {
			return count, reclaimed, fmt.Errorf("blob %s: %w", ref.SHA256, err)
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
		return false, false, ErrIntegrity
	}
	src, info, _, err := openBlob(c.hot.root, ref.SHA256, ref.SizeBytes)
	if src == nil {
		c.copies.hotGone(ref.SHA256)
		return false, false, err
	}
	defer src.Close()
	path := blobPath("", ref.SHA256)
	if c.restoring.Load() {
		// Keep a fresh hot copy authoritative over any legacy tombstone
		// while the cutover still consults the old expiry markers.
		if _, err := root.Lstat(path + ".expired"); !missing(err) {
			return false, false, err
		}
	}
	current, err := root.Lstat(path)
	if err != nil && !missing(err) {
		return false, false, err
	}
	if current != nil && !current.Mode().IsRegular() {
		return false, false, ErrIntegrity
	}
	previous, known := c.copies.cold(ref.SHA256)
	if current != nil && known && os.SameFile(previous.info, current) && previous.info.ModTime().Equal(current.ModTime()) {
		if c.clock.Now().Before(previous.ready) {
			return true, false, nil
		}
		err := c.flush(root, path)
		if err == nil {
			err = c.verify(root, path, ref, ctx)
		}
		if err == nil {
			if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
				return false, false, nil
			}
			defer c.mutations.Delete(ref.SHA256)
			// Recheck the namespace after reading through the fresh handle.
			after, err := root.Lstat(path)
			if err != nil || !os.SameFile(current, after) || !current.ModTime().Equal(after.ModTime()) {
				c.copies.coldGone(ref.SHA256)
				return false, false, err
			}
			if err := c.checkVolume(root); err != nil {
				return false, false, err
			}
			removed, err := c.hot.unlinkVerified(ctx, ref, info, paused)
			return false, removed, err
		}
		if !missing(err) && !errors.Is(err, ErrIntegrity) {
			return false, false, err
		}
		current = nil
	}

	c.copies.coldGone(ref.SHA256)
	return c.save(ctx, root, src, info, path, ref, current, paused)
}

// save makes the share hold ref. A copy already there under the final name
// was complete and synced before it got that name. It is flushed again and
// starts a new age; its bytes are verified before it can become the only copy.
func (c *ColdTier) save(ctx context.Context, root *os.Root, src *os.File, info fs.FileInfo, path string, ref contract.FileRef, current fs.FileInfo, paused func() bool) (prepared, removed bool, err error) {
	if current == nil || current.Size() != ref.SizeBytes {
		current, err = c.copy(ctx, root, src, info, path, ref, paused)
		if err != nil || current == nil {
			return false, false, err
		}
		c.copies.mu.Lock()
		c.copies.lastCopied = c.clock.Now()
		c.copies.mu.Unlock()
	}
	// The rename reaches the share's journal with this flush.
	if err := c.flush(root, path); err != nil {
		return false, false, err
	}
	c.copies.copied(ref, coldCopy{current, c.clock.Now().Add(coldMinAge)})
	return true, false, nil
}

func (c *ColdTier) copy(ctx context.Context, root *os.Root, src *os.File, original fs.FileInfo, path string, ref contract.FileRef, paused func() bool) (fs.FileInfo, error) {
	if err := c.checkVolume(root); err != nil {
		return nil, err
	}
	// Discard the previous driver's incomplete copy before measuring
	// free space. Only this queue's demotion driver uses this name.
	tmp := filepath.Join("tmp", "cold-tier.partial")
	if err := root.Remove(tmp); err != nil && !missing(err) {
		return nil, err
	}
	release, err := c.space.reserve(uint64(ref.SizeBytes), c.floor, func() (uint64, uint64, error) {
		return c.disk(root)
	})
	if err != nil {
		return nil, err
	}
	defer release()
	if err := root.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if err := root.MkdirAll("tmp", 0o700); err != nil {
		return nil, err
	}
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	defer root.Remove(tmp)
	h := sha256.New()
	turn := newTurn(ctx, c.clock, src, func() bool { return c.hot.Demand() == 0 })
	defer turn.end()
	n, err := io.Copy(turn.writer(io.MultiWriter(f, h)), c.budget.reader(ctx, turn.reader(coldSource{src, paused})))
	if err == nil && (n != ref.SizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.SHA256) {
		err = ErrIntegrity
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
		return nil, nil
	}
	defer c.mutations.Delete(ref.SHA256)
	if paused() {
		return nil, errColdPaused
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Retention can expire the source while we read its open descriptor.
	// Publish only while the same hot inode and the checked share remain.
	hot, current, _, err := openBlob(c.hot.root, ref.SHA256, ref.SizeBytes)
	if hot == nil {
		return nil, err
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
	return root.Lstat(path)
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
	if f == nil {
		return false, err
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
	return c.remove(ctx, ref, func() (bool, error) { return true, nil })
}

func (c *ColdTier) remove(ctx context.Context, ref contract.FileRef, current func() (bool, error)) error {
	if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
		return unavailable()
	}
	defer c.mutations.Delete(ref.SHA256)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if changed, err := c.hot.expireGuarded(ctx, ref, current); err != nil || !changed {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := c.open()
	if err != nil {
		return err
	}
	defer root.Close()
	path := blobPath("", ref.SHA256)
	c.copies.forget(ref.SHA256)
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
