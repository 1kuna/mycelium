package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/semaphore"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Kept files are the ones this machine never evicts: each is a name in
// kept/ beside the cache's files/. The name is the whole record, so it
// survives a restart, and only the queue's holdings reply adds or removes
// one (contract.HoldingsReply). A kept file usually shares its bytes with
// the cache entry of the same digest, which eviction then leaves alone.
func keptPath(cache, sha string) string { return filepath.Join(cache, "kept", sha) }

// Keeper is a worker's kept files, as the holdings reporter drives them.
type Keeper struct {
	s     *Stager
	offer bool

	mu       sync.Mutex
	reader   *semaphore.Weighted
	fetching map[string]*fileTask
	failed   []string
	sound    []string             // files hashed again and found whole, for the next report
	checking map[string]*fileTask // files being hashed again
	changed  atomic.Bool          // a kept name appeared or went since the reporter last listed them
}

// Keep reports existing kept files and applies releases. An offer also
// lets the queue ask for new copies inside the current reservation.
func (s *Stager) Keep(offer bool) *Keeper {
	k := &Keeper{s: s, offer: offer, reader: semaphore.NewWeighted(1),
		fetching: map[string]*fileTask{}, checking: map[string]*fileTask{}}
	s.keeper = k
	if err := os.MkdirAll(filepath.Join(s.root, "kept"), 0o755); err != nil {
		log.Printf("files: no kept files: %v", err)
	}
	s.sweep.Register(k)
	return k
}

// Entries counts kept files against the reservation as in use, so no
// eviction pass removes one. Remove refuses for the same reason.
func (k *Keeper) Entries() []contract.CacheEntry {
	items, _ := os.ReadDir(filepath.Join(k.s.root, "kept"))
	out := make([]contract.CacheEntry, 0, len(items))
	for _, item := range items {
		if info, err := item.Info(); err == nil && validSHA(item.Name()) {
			out = append(out, contract.CacheEntry{Key: "kept/" + item.Name(), Volume: k.s.root, Bytes: uint64(info.Size()), InUse: true, LastUsed: info.ModTime()})
		}
	}
	return out
}

func (k *Keeper) Remove(context.Context, string) error {
	return errors.New("kept files are not evicted")
}

func (k *Keeper) lent() uint64 {
	if sweep, ok := k.s.sweep.(*sweeper); k.offer && ok {
		sweep.spaceMu.Lock()
		defer sweep.spaceMu.Unlock()
		return sweep.lent
	}
	return 0
}

// room is what this machine can still keep, and the bytes of a refused
// write that its kept files stand in the way of.
func (k *Keeper) room() (room, short int64) {
	var kept uint64
	for _, e := range k.Entries() {
		kept += e.Bytes
	}
	if kept > 0 {
		short = int64(Refused(k.s.sweep))
	}
	lent := k.lent()
	return int64(lent - min(lent, kept)), short
}

// apply carries out one holdings reply. Drops finish before it returns, so
// the next report never lists a file the queue was told is gone. Hashes
// and transfers run off the reporter's path.
func (k *Keeper) apply(ctx context.Context, reply contract.HoldingsReply) {
	// A folder's modification time can be too coarse to show a change made
	// just after a listing, so every keep and drop asks for a new one.
	if len(reply.Drop)+len(reply.Keep) > 0 {
		defer k.changed.Store(true)
	}
	for _, sha := range reply.Drop {
		if validSHA(sha) {
			k.drop(sha)
		}
	}
	// A job's copies replace each other every few seconds, so those it is past
	// would soon push everything else out of the cache.
	for _, sha := range reply.Gone {
		_ = k.s.Remove(ctx, "files/"+sha)
	}
	k.schedule(ctx, k.checking, reply.Check, k.check)
	k.schedule(ctx, k.fetching, reply.Keep, func(ctx context.Context, ref contract.FileRef) {
		err := ErrNoRoom // an older queue may still have an outstanding keep
		if k.lent() > 0 {
			err = k.fetch(ctx, ref)
		}
		if err != nil {
			k.mu.Lock()
			if ctx.Err() == nil {
				k.failed = append(k.failed, ref.SHA256)
			}
			k.mu.Unlock()
			if ctx.Err() == nil {
				log.Printf("files: could not keep %s: %v", ref.SHA256, err)
			}
		}
	})
}

type fileTask struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// Deduplicate by file. A transfer can retry indefinitely, so unrelated
// keeps and checks must progress independently.
func (k *Keeper) schedule(ctx context.Context, pending map[string]*fileTask, refs []contract.FileRef, run func(context.Context, contract.FileRef)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, ref := range refs {
		if task := pending[ref.SHA256]; !validRef(ref) || task != nil && task.ctx.Err() == nil {
			continue
		}
		child, cancel := context.WithCancel(ctx)
		task := &fileTask{child, cancel}
		pending[ref.SHA256] = task
		go func() {
			defer cancel()
			run(child, ref)
			k.changed.Store(true)
			k.mu.Lock()
			if pending[ref.SHA256] == task {
				delete(pending, ref.SHA256)
			}
			k.mu.Unlock()
		}()
	}
}

// Pace only background disk verification. Never hold this permit while
// waiting for another writer or for bytes from the network.
func (k *Keeper) verify(ctx context.Context, path string, ref contract.FileRef) (bool, error) {
	if err := k.reader.Acquire(ctx, 1); err != nil {
		return false, err
	}
	defer k.reader.Release(1)
	defer localfs.BackgroundIO()()
	return k.s.verifiedFile(ctx, path, ref)
}

// takeFailed is the keeps that failed, and the files found whole, since
// it was last asked.
func (k *Keeper) takeFailed() (failed, sound []string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	failed, sound = k.failed, k.sound
	k.failed, k.sound = nil, nil
	return failed, sound
}

// check hashes a file a fetcher could not verify from this machine. Leave
// unreadable files unreported for another check when the queue next asks.
func (k *Keeper) check(ctx context.Context, ref contract.FileRef) {
	// A repair must not publish a replacement between hashing and
	// unlinking a bad generation.
	lock := k.s.keyLock(contract.FileKey(ref))
	if lock.Acquire(ctx, 1) != nil {
		return
	}
	defer lock.Release(1)
	whole, failed := false, false
	for _, path := range []string{keptPath(k.s.root, ref.SHA256), filepath.Join(k.s.root, contract.FileKey(ref))} {
		ok, err := k.verify(ctx, path, ref)
		whole = whole || ok
		if err != nil {
			failed = true
			log.Printf("files: could not check %s: %v", path, err)
		}
	}
	k.mu.Lock()
	if whole && !failed {
		k.sound = append(k.sound, ref.SHA256)
	}
	k.mu.Unlock()
}

// fetch verifies existing files off the reporter's path. A staging miss
// and a keep for the same shard share the download and the file key lock.
func (k *Keeper) fetch(ctx context.Context, ref contract.FileRef) error {
	key := contract.FileKey(ref)
	lock := k.s.keyLock(key)
	if err := lock.Acquire(ctx, 1); err != nil {
		return err
	}
	defer lock.Release(1)
	ctx = WithBackground(ctx)
	kept := keptPath(k.s.root, ref.SHA256)
	if ok, err := k.verify(ctx, kept, ref); ok || err != nil {
		return err
	}
	cached := filepath.Join(k.s.root, key)
	if ok, err := k.verify(ctx, cached, ref); err != nil {
		return err
	} else if !ok {
		if err := k.s.installFile(ctx, ref, cached, k.s.fromQueue(ref)); err != nil {
			return err
		}
	}
	// Only publication races a drop. Keep the reader scan, transfer
	// and directory sync outside the critical section.
	if err := k.publish(ctx, cached, kept, k.s.link); err != nil {
		if ctx.Err() != nil || k.s.inUse(key) {
			return err
		}
		// A volume without hard links: the kept name takes the bytes.
		if err := k.publish(ctx, cached, kept, os.Rename); err != nil {
			return err
		}
	}
	return localfs.SyncParent(kept)
}

func (k *Keeper) publish(ctx context.Context, cached, kept string, move func(string, string) error) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return move(cached, kept)
}

// drop removes the kept name. Bytes the cache shares stay there as an
// ordinary entry, which eviction may now take.
func (k *Keeper) drop(sha string) {
	k.mu.Lock()
	if task := k.fetching[sha]; task != nil {
		task.cancel()
	}
	k.mu.Unlock()
	kept := keptPath(k.s.root, sha)
	if err := os.Remove(kept); err != nil && !missing(err) {
		log.Printf("files: could not drop %s: %v", sha, err)
		return
	}
	_ = localfs.SyncParent(kept)
}

// Adopt copies a file this machine is about to upload into its cache,
// read through the same open handle, so the second kept copy of a result
// is the producer's own and nothing is sent for it. It runs before the
// upload: the queue places a new file's copies on what machines list after
// it lands. It is a cache write like any other, skipped with no idle room.
// A machine that lends nothing to keep files in skips it unless wanted: a
// waiting job reads the file, so it can run here without fetching it.
// Adopt returns the cached content identity, or a zero reference on a miss.
func (s *Stager) Adopt(ctx context.Context, f *os.File, wanted bool) contract.FileRef {
	return s.adopt(ctx, f, wanted, false)
}

// AdoptArchive caches a completed worker-owned environment archive. The
// caller keeps the archive immutable and removes its temporary name.
func (s *Stager) AdoptArchive(ctx context.Context, f *os.File) {
	s.adopt(ctx, f, false, runtime.GOOS != "windows")
}

func (s *Stager) adopt(ctx context.Context, f *os.File, wanted, archive bool) contract.FileRef {
	info, err := f.Stat()
	if !wanted && (s.keeper == nil || s.keeper.lent() == 0) || err != nil || !info.Mode().IsRegular() {
		return contract.FileRef{}
	}
	ctx = WithBackground(ctx)
	release, err := s.reserveFile(ctx, s.root, "tmp/adopt/data", uint64(info.Size()))
	if err != nil {
		return contract.FileRef{}
	}
	defer release()
	work, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "adopt-")
	if err != nil {
		return contract.FileRef{}
	}
	defer os.RemoveAll(work)
	tmp := filepath.Join(work, "data")
	source := contextReader{ctx, io.NewSectionReader(f, 0, info.Size())}
	var ref contract.FileRef
	if archive && s.link(f.Name(), tmp) == nil {
		// The named inode must be the archive opened by the caller.
		got, statErr := os.Lstat(tmp)
		if statErr != nil || !os.SameFile(info, got) || f.Chmod(0o444) != nil || f.Sync() != nil {
			return contract.FileRef{}
		}
		ref, err = hashContent(source)
	} else {
		out, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o444)
		if err != nil {
			return contract.FileRef{}
		}
		h := sha256.New()
		n, err := io.Copy(io.MultiWriter(out, h), source)
		if err := errors.Join(err, out.Sync(), out.Close()); err != nil {
			return contract.FileRef{}
		}
		ref = contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: n}
	}
	if err != nil || ref.SizeBytes != info.Size() {
		return contract.FileRef{}
	}
	key := contract.FileKey(ref)
	lock := s.keyLock(key)
	if lock.Acquire(ctx, 1) != nil {
		return contract.FileRef{}
	}
	defer lock.Release(1)
	path := filepath.Join(s.root, key)
	if ok, err := s.verifiedFile(ctx, path, ref); err != nil {
		return contract.FileRef{}
	} else if ok {
		return ref
	}
	if err := os.Rename(tmp, path); err != nil {
		return contract.FileRef{}
	}
	return ref
}
