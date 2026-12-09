package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// WithStoreLocation keeps the former local store readable while moving to
// root. Set mount for a pre-provisioned store on a mounted filesystem.
func WithStoreLocation(legacy, mount string) StoreOption {
	return func(s *Store) {
		if legacy != "" && filepath.Clean(legacy) != filepath.Clean(s.root) {
			s.legacy = legacy
		}
		s.mount = mount
	}
}

// WithMigrationPause fences legacy source removal, including a request
// that would otherwise move a legacy upload while the pass is paused.
func WithMigrationPause(paused func() bool) StoreOption {
	return func(s *Store) { s.paused = paused }
}

func (s *Store) isPaused() bool { return s.paused != nil && s.paused() }

// Migration counts bytes independently verified at their destination before
// their local copies were unlinked. Size is logical content, including links.
type Migration struct {
	Files int
	Bytes int64
}

// Migrate moves immutable blobs and settled upload sessions from the old
// store. Ordinary reads, uploads and retention continue throughout the pass.
func (s *Store) Migrate(ctx context.Context, paused func() bool, progress func(Migration)) error {
	held := func() bool { return s.isPaused() || paused != nil && paused() }
	next := func() bool { return ctx.Err() == nil && !held() }
	if s.legacy == "" || !next() {
		return ctx.Err()
	}
	root, err := s.pin(true)
	if err != nil {
		return err
	}
	defer root.Close()
	if s.mount != "" && s.durableSync == nil {
		return unavailable()
	}
	old, err := os.OpenRoot(s.legacy)
	if missing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer old.Close()
	shards, err := rootedDir(old, "blobs")
	if err != nil && !missing(err) {
		return err
	}
	var out Migration
	var capacity error
	report := func(n int64) {
		out.Files++
		out.Bytes += n
		if progress != nil {
			progress(out)
		}
	}
	for _, shard := range shards {
		if !shard.IsDir() || len(shard.Name()) != 2 {
			continue
		}
		if !next() {
			return ctx.Err()
		}
		entries, err := rootedDir(old, filepath.Join("blobs", shard.Name()))
		if err != nil {
			return err
		}
		for _, e := range entries {
			if !next() {
				return ctx.Err()
			}
			sha, expired := strings.CutSuffix(e.Name(), ".expired")
			if !validSHA(sha) || sha[:2] != shard.Name() || !e.Type().IsRegular() {
				continue
			}
			if expired {
				if err := s.moveExpired(ctx, root, old, sha, held); err != nil {
					return err
				}
				continue
			}
			n, moved, err := s.moveBlob(ctx, root, old, sha, held)
			if err != nil {
				if atFloor(err) {
					capacity = err
					continue
				}
				return fmt.Errorf("migrate blob %s: %w", sha, err)
			}
			if moved {
				report(n)
			}
		}
	}
	sessions, err := uploads(old)
	if missing(err) {
		return capacity
	}
	if err != nil {
		return err
	}
	for _, st := range sessions {
		if !next() {
			return ctx.Err()
		}
		wctx, release, ok := s.tryWriter(ctx, st.SHA256)
		if !ok {
			continue
		}
		n, moved, err := s.moveUploadFrom(wctx, root, old, st.SHA256, held)
		release()
		if err != nil {
			if atFloor(err) {
				capacity = err
				continue
			}
			if errors.Is(err, context.Canceled) && ctx.Err() == nil {
				continue // the current uploader took ownership
			}
			return fmt.Errorf("migrate upload %s: %w", st.SHA256, err)
		}
		if moved {
			report(n)
		}
	}
	return errors.Join(ctx.Err(), capacity)
}

func atFloor(err error) bool {
	var e *contract.APIError
	return errors.As(err, &e) && e.Code == contract.CodeFileStoreCapacity
}

func (s *Store) moveExpired(ctx context.Context, root, old *os.Root, sha string, paused func() bool) error {
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	// Recheck under the publication fence. The sweep may have already
	// finished or left a fresh replacement in the primary store.
	if exists, err := rootedExists(old, goneName(sha)); !exists || err != nil {
		return err
	}
	f, info, gone, err := openBlob(root, sha, -1)
	if err != nil {
		return err
	}
	if f != nil {
		f.Close()
		ref := contract.FileRef{SHA256: sha, SizeBytes: info.Size()}
		if err := s.confirmPublished(ctx, root, ref); err != nil {
			return err
		}
	} else {
		if !gone {
			if err := makeShard(root, sha); err != nil {
				return err
			}
			if err := rootedWrite(root, goneName(sha), nil); err != nil {
				return err
			}
		}
		if err := s.flushTombstone(ctx, root, sha); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil || paused() {
		return err
	}
	if err := rootedUnlink(old, blobName(sha)); err != nil {
		return err
	}
	return rootedUnlink(old, goneName(sha))
}

func (s *Store) moveBlob(ctx context.Context, root, old *os.Root, sha string, paused func() bool) (int64, bool, error) {
	src, info, gone, err := openBlob(old, sha, -1)
	if gone || src == nil || err != nil {
		return 0, false, err
	}
	defer src.Close()
	ref := contract.FileRef{SHA256: sha, SizeBytes: info.Size()}
	target := blobName(sha)
	seed := filepath.Join("seed", sha[:2], sha)
	var path string
	// A previous pass or a preload can supply the bytes. A size match alone
	// never earns an unlink, including after an unclean stop.
	for _, p := range []string{target, seed} {
		fits, err := matchesBlob(ctx, root, p, ref)
		if err != nil {
			return 0, false, err
		}
		if fits {
			path = p
			break
		}
	}
	if path == "" {
		release, err := s.reserve(root, uint64(info.Size()), "migration")
		if err != nil {
			return 0, false, err
		}
		defer release()
		path, err = s.copyBlob(root, contextReader{ctx, src}, ref)
		if err != nil {
			return 0, false, err
		}
		defer root.Remove(path)
	}

	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	current, err := old.Lstat(blobName(sha))
	if missing(err) {
		return 0, false, nil // retention finished during the copy
	}
	if err != nil || !os.SameFile(info, current) {
		return 0, false, err
	}
	for _, dir := range []*os.Root{root, old} {
		if gone, err := rootedExists(dir, goneName(sha)); gone || err != nil {
			return 0, false, err // retention's tombstone must win
		}
	}
	if path != target {
		if err := rootedSyncFile(root, path); err != nil {
			return 0, false, err
		}
		if err := s.publish(root, sha, path); err != nil {
			return 0, false, err
		}
	}
	if err := s.confirmPublished(ctx, root, ref); err != nil {
		return 0, false, err
	}
	if pending, err := rootedExists(root, pendingName(sha)); err != nil {
		return 0, false, err
	} else if pending {
		if err := rootedUnlink(root, pendingName(sha)); err != nil {
			return 0, false, err
		}
		if err := s.flush(ctx, root); err != nil {
			return 0, false, err
		}
	}
	if err := ctx.Err(); err != nil || paused() {
		return 0, false, err
	}
	if err := rootedUnlink(old, target); err != nil {
		return 0, false, err
	}
	return ref.SizeBytes, true, nil
}

func matchesBlob(ctx context.Context, root *os.Root, name string, ref contract.FileRef) (bool, error) {
	f, err := root.Open(name)
	if missing(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		return false, err
	}
	h := sha256.New()
	n, err := io.Copy(h, contextReader{ctx, f})
	return err == nil && n == ref.SizeBytes && hex.EncodeToString(h.Sum(nil)) == ref.SHA256, err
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

// lookupUpload supplies HEAD with the last acknowledged offset even when
// the share is temporarily unavailable. A miss at both locations may straddle
// publication of the primary state and unlink of the old one.
func (s *Store) lookupUpload(sha string) (uploadState, error) {
	primary := func() (uploadState, error) {
		root, err := s.pin(false)
		if err != nil {
			return uploadState{}, err
		}
		defer root.Close()
		return readUpload(root, sha)
	}
	st, err := primary()
	if s.legacy == "" || err == nil {
		return st, err
	}
	old, err := os.OpenRoot(s.legacy)
	if err == nil {
		defer old.Close()
		if st, err := readUpload(old, sha); !missing(err) {
			return st, err
		}
	} else if !missing(err) {
		return uploadState{}, err
	}
	return primary()
}

// moveUpload runs under upload-writer ownership, including on PATCH.
func (s *Store) moveUpload(ctx context.Context, root *os.Root, sha string) error {
	if s.legacy == "" {
		return nil
	}
	old, err := os.OpenRoot(s.legacy)
	if missing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer old.Close()
	_, _, err = s.moveUploadFrom(ctx, root, old, sha, s.isPaused)
	return err
}

func (s *Store) moveUploadFrom(ctx context.Context, root, old *os.Root, sha string, paused func() bool) (int64, bool, error) {
	st, err := readUpload(old, sha)
	if missing(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if paused() {
		return 0, false, unavailable()
	}
	// Retention and publication serialize on the placement fence. Look
	// for the finished file first: the primary state could outlive its data
	// if publication was interrupted.
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	dest := blobName(sha)
	f, _, _, err := openBlob(root, sha, st.Size)
	if err != nil {
		return 0, false, err
	}
	if f != nil {
		f.Close()
		if err := s.confirmPublished(ctx, root, contract.FileRef{SHA256: sha, SizeBytes: st.Size}); err != nil {
			return 0, false, err
		}
	} else {
		dest = uploadName(sha)
		if have, err := readUpload(root, sha); err == nil {
			if have.Size != st.Size || have.Offset < st.Offset {
				return 0, false, ErrIntegrity
			}
		} else if !missing(err) {
			return 0, false, err
		} else if err := s.copyUpload(ctx, root, old, st); err != nil {
			return 0, false, err
		}
		if err := rootedSyncFile(root, stateName(sha)); err != nil {
			return 0, false, err
		}
		if err := rootedSyncFile(root, dest); err != nil {
			return 0, false, err
		}
		if err := s.flush(ctx, root); err != nil {
			return 0, false, err
		}
		have, err := readUpload(root, sha)
		if err != nil {
			return 0, false, err
		}
		if have.Size != st.Size || have.Offset < st.Offset {
			return 0, false, ErrIntegrity
		}
	}
	prefix, err := root.Open(dest)
	if err != nil {
		return 0, false, err
	}
	_, err = verifiedPrefix(ctx, prefix, st)
	if err := errors.Join(err, prefix.Close()); err != nil {
		return 0, false, err
	}
	if err := ctx.Err(); err != nil || paused() {
		return 0, false, err
	}
	// Keep the old state until the data unlink succeeds so an interrupted
	// cleanup can find the session and verify the durable primary again.
	if err := rootedUnlink(old, uploadName(sha)); err != nil {
		return 0, false, err
	}
	if err := rootedUnlink(old, stateName(sha)); err != nil {
		return 0, false, err
	}
	return st.Offset, true, nil
}

func (s *Store) copyUpload(ctx context.Context, root, old *os.Root, st uploadState) error {
	release, err := s.reserve(root, uint64(st.Size), "migration")
	if err != nil {
		return err
	}
	defer release()
	src, err := old.Open(uploadName(st.SHA256))
	if err != nil {
		return err
	}
	defer src.Close()
	info, err := old.Stat(stateName(st.SHA256))
	if err != nil {
		return err
	}
	tmp, name, err := rootedTemp(root, "tmp")
	if err != nil {
		return err
	}
	defer root.Remove(name)
	_, err = io.CopyN(tmp, contextReader{ctx, src}, st.Offset)
	if err == nil {
		_, err = tmp.Seek(0, io.SeekStart)
	}
	if err == nil {
		_, err = verifiedPrefix(ctx, tmp, st)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err := localfs.RenameInRoot(root, name, uploadName(st.SHA256)); err != nil {
		return err
	}
	if err := writeUpload(root, st); err != nil {
		return err
	}
	return root.Chtimes(stateName(st.SHA256), info.ModTime(), info.ModTime())
}
