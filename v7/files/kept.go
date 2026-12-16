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
	"sync"
	"sync/atomic"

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
	s    *Stager
	lent uint64

	mu       sync.Mutex
	fetching map[string]struct{}
	failed   []string
	sound    []string            // files hashed again and found whole, for the next report
	checking map[string]struct{} // files being hashed again
	changed  atomic.Bool         // a kept name appeared or went since the reporter last listed them
}

// Keep lets the queue ask this machine to keep files inside the lent
// bytes of its reservation. With nothing lent it keeps none.
func (s *Stager) Keep(lent uint64) *Keeper {
	k := &Keeper{s: s, lent: lent, fetching: map[string]struct{}{}, checking: map[string]struct{}{}}
	s.keeps = lent > 0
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
	return int64(k.lent - min(k.lent, kept)), short
}

// apply carries out one holdings reply. Drops finish before it returns, so
// the next report never lists a file the queue was told is gone. Keeps that
// need a transfer run on their own and report when they fail.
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
	for _, ref := range reply.Check {
		k.mu.Lock()
		_, busy := k.checking[ref.SHA256]
		k.checking[ref.SHA256] = struct{}{}
		k.mu.Unlock()
		if validRef(ref) && !busy {
			go k.check(ref)
		}
	}
	for _, ref := range reply.Keep {
		if !validRef(ref) {
			continue
		}
		if done, err := k.link(ref); done || err != nil {
			k.fail(ref.SHA256, err)
			continue
		}
		k.mu.Lock()
		_, busy := k.fetching[ref.SHA256]
		k.fetching[ref.SHA256] = struct{}{}
		k.mu.Unlock()
		if busy {
			continue
		}
		go func() {
			err := k.fetch(ctx, ref)
			k.changed.Store(true)
			k.mu.Lock()
			delete(k.fetching, ref.SHA256)
			k.mu.Unlock()
			k.fail(ref.SHA256, err)
		}()
	}
}

func (k *Keeper) fail(sha string, err error) {
	if err == nil {
		return
	}
	log.Printf("files: could not keep %s: %v", sha, err)
	k.mu.Lock()
	k.failed = append(k.failed, sha)
	k.mu.Unlock()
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

// check hashes a file a fetcher could not verify from this machine. Only a
// hash that ran to the end and differs proves the bytes are not the file
// they are named for: then the name goes. A file that could not be read
// stays, unreported, and is hashed again when the queue next asks. A whole
// file is reported sound.
func (k *Keeper) check(ref contract.FileRef) {
	whole := true
	for _, path := range []string{keptPath(k.s.root, ref.SHA256), filepath.Join(k.s.root, contract.FileKey(ref))} {
		got, err := hashFile(path)
		switch {
		case missing(err):
		case err != nil:
			whole = false
			log.Printf("files: could not check %s: %v", path, err)
		case got != ref:
			whole = false
			log.Printf("files: %s does not match its digest; removing it", path)
			_ = os.Remove(path)
		}
	}
	k.mu.Lock()
	delete(k.checking, ref.SHA256)
	if whole {
		k.sound = append(k.sound, ref.SHA256)
	}
	k.mu.Unlock()
	k.changed.Store(true)
}

// link keeps a file the cache already holds, without copying it.
func (k *Keeper) link(ref contract.FileRef) (bool, error) {
	kept := keptPath(k.s.root, ref.SHA256)
	if info, err := os.Lstat(kept); err == nil && info.Size() == ref.SizeBytes {
		return true, nil
	}
	key := contract.FileKey(ref)
	lock := k.s.keyLock(key)
	lock.Lock()
	defer lock.Unlock()
	cached := filepath.Join(k.s.root, key)
	if info, err := os.Stat(cached); err != nil || info.Size() != ref.SizeBytes {
		return false, nil
	}
	if err := os.Link(cached, kept); err != nil {
		if k.s.inUse(key) {
			return false, err
		}
		// A volume without hard links: the kept name takes the bytes.
		if err := os.Rename(cached, kept); err != nil {
			return false, err
		}
	}
	return true, localfs.SyncParent(kept)
}

// fetch downloads a file from a machine that holds it, verified and synced
// before the kept name appears, then shares the bytes with the cache.
func (k *Keeper) fetch(ctx context.Context, ref contract.FileRef) error {
	ctx = WithBackground(ctx)
	release, err := k.s.reserveFile(ctx, k.s.root, "tmp/keep/data", uint64(ref.SizeBytes))
	if err != nil {
		return err
	}
	defer release()
	work, err := os.MkdirTemp(filepath.Join(k.s.root, "tmp"), "keep-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	tmp := filepath.Join(work, "data")
	if err := k.s.t.Get(ctx, ref, tmp); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o444); err != nil {
		return err
	}
	kept := keptPath(k.s.root, ref.SHA256)
	if err := os.Rename(tmp, kept); err != nil {
		return err
	}
	if err := localfs.SyncParent(kept); err != nil {
		return err
	}
	key := contract.FileKey(ref)
	lock := k.s.keyLock(key)
	lock.Lock()
	defer lock.Unlock()
	if err := os.Link(kept, filepath.Join(k.s.root, key)); err != nil && !errors.Is(err, os.ErrExist) {
		log.Printf("files: kept %s is not in the cache: %v", ref.SHA256, err)
	}
	return nil
}

// drop removes the kept name. Bytes the cache shares stay there as an
// ordinary entry, which eviction may now take.
func (k *Keeper) drop(sha string) {
	kept := keptPath(k.s.root, sha)
	if err := os.Remove(kept); err != nil && !missing(err) {
		log.Printf("files: could not drop %s: %v", sha, err)
		return
	}
	_ = localfs.SyncParent(kept)
}

// adoptions remembers the files Adopt last copied, by path, so an upload
// that is tried again does not copy an unchanged file again.
type adoptions struct {
	mu   sync.Mutex
	seen map[string]adoption
}

type adoption struct {
	info os.FileInfo
	key  string
}

// Adopt copies a file this machine is about to upload into its cache,
// read through the same open handle, so the second kept copy of a result
// or checkpoint is the producer's own and nothing is sent for it. It runs
// before the upload: the queue places a new file's copies on what machines
// list after it lands. It is a cache write like any other, skipped with no
// idle room, and a machine that lends nothing to keep files in skips it
// altogether. A file that has not changed since it was last adopted, and
// is still in the cache, is not copied again.
func (s *Stager) Adopt(ctx context.Context, f *os.File) {
	info, err := f.Stat()
	if !s.keeps || err != nil || !info.Mode().IsRegular() {
		return
	}
	s.adopted.mu.Lock()
	last, again := s.adopted.seen[f.Name()]
	s.adopted.mu.Unlock()
	if again && os.SameFile(last.info, info) && last.info.Size() == info.Size() && last.info.ModTime().Equal(info.ModTime()) {
		if _, err := os.Stat(filepath.Join(s.root, last.key)); err == nil {
			return
		}
	}
	ctx = WithBackground(ctx)
	release, err := s.reserveFile(ctx, s.root, "tmp/adopt/data", uint64(info.Size()))
	if err != nil {
		return
	}
	defer release()
	work, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "adopt-")
	if err != nil {
		return
	}
	defer os.RemoveAll(work)
	tmp := filepath.Join(work, "data")
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o444)
	if err != nil {
		return
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(out, h), io.NewSectionReader(f, 0, info.Size()))
	if err := errors.Join(err, out.Sync(), out.Close()); err != nil || n != info.Size() {
		return
	}
	ref := contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: n}
	key := contract.FileKey(ref)
	lock := s.keyLock(key)
	lock.Lock()
	defer lock.Unlock()
	path := filepath.Join(s.root, key)
	if _, err := os.Stat(path); err != nil {
		if err := os.Rename(tmp, path); err != nil {
			return
		}
	}
	s.adopted.mu.Lock()
	if len(s.adopted.seen) >= 1024 {
		s.adopted.seen = nil // attempts that ended long ago
	}
	if s.adopted.seen == nil {
		s.adopted.seen = map[string]adoption{}
	}
	s.adopted.seen[f.Name()] = adoption{info, key}
	s.adopted.mu.Unlock()
}
