package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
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

// Migration counts bytes independently verified at their destination before
// their local copies were unlinked. Size is logical content, including links.
type Migration struct {
	Files int
	Bytes int64
}

// Migrate moves immutable blobs and settled upload sessions from the old
// store. A verified rename precedes every source unlink. Repeating a pass
// after that rename verifies the installed bytes before retrying the unlink.
// Ordinary reads, uploads and retention continue throughout the pass.
func (s *Store) Migrate(ctx context.Context, paused func() bool, progress func(Migration)) error {
	if s.legacy == "" {
		return nil
	}
	if err := s.ready(); err != nil {
		return err
	}
	next := func() bool { return ctx.Err() == nil && (paused == nil || !paused()) }
	root := filepath.Join(s.legacy, "blobs")
	shards, err := os.ReadDir(root)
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
		entries, err := os.ReadDir(filepath.Join(root, shard.Name()))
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
				if err := s.moveExpired(sha); err != nil {
					return err
				}
				continue
			}
			n, moved, err := s.moveBlob(ctx, sha)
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
	for _, st := range uploads(s.legacy) {
		if !next() {
			return ctx.Err()
		}
		_, release, ok := s.tryWriter(ctx, st.SHA256)
		if !ok {
			continue
		}
		err := s.moveUpload(st.SHA256)
		release()
		if err != nil {
			if atFloor(err) {
				capacity = err
				continue
			}
			return fmt.Errorf("migrate upload %s: %w", st.SHA256, err)
		}
		if remains, err := exists(uploadPath(s.legacy, st.SHA256) + ".state"); !remains && err == nil {
			report(st.Offset)
		}
	}
	return errors.Join(ctx.Err(), capacity)
}

func atFloor(err error) bool {
	var e *contract.APIError
	return errors.As(err, &e) && e.Code == contract.CodeFileStoreCapacity
}

func (s *Store) moveExpired(sha string) error {
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	if err := s.ready(); err != nil {
		return err
	}
	f, _, gone, err := openBlob(s.root, sha, -1)
	if err != nil {
		return err
	}
	if f != nil {
		f.Close()
	}
	if f == nil && !gone {
		if err := s.makeShard(sha); err != nil {
			return err
		}
		if err := writeAtomic(s.gonePath(sha), nil); err != nil {
			return err
		}
	}
	old := blobPath(s.legacy, sha)
	if err := unlink(old); err != nil {
		return err
	}
	return unlink(old + ".expired")
}

func (s *Store) moveBlob(ctx context.Context, sha string) (int64, bool, error) {
	old := blobPath(s.legacy, sha)
	src, info, gone, err := openBlob(s.legacy, sha, -1)
	if gone || src == nil || err != nil {
		return 0, false, err
	}
	defer src.Close()
	ref := contract.FileRef{SHA256: sha, SizeBytes: info.Size()}
	if err := s.ready(); err != nil {
		return 0, false, err
	}
	target := s.blobPath(sha)
	staged := filepath.Join(s.root, "seed", sha[:2], sha)
	var path string
	// A previous pass or a preload can supply the bytes. A size match alone
	// never earns an unlink, including after an unclean stop.
	for _, p := range []string{target, staged} {
		matches, err := matchesBlob(ctx, p, ref)
		if err != nil {
			return 0, false, err
		}
		if matches {
			path = p
			break
		}
	}
	if path == "" {
		release, err := s.reserve(uint64(info.Size()), "migration")
		if err != nil {
			return 0, false, err
		}
		defer release()
		path = filepath.Join(s.root, "tmp", randomName())
		defer os.Remove(path)
		if err := copyVerifiedFile(contextReader{ctx, src}, path, ref); err != nil {
			return 0, false, err
		}
		if ok, err := matchesBlob(ctx, path, ref); !ok {
			return 0, false, errors.Join(ErrIntegrity, err)
		}
	}

	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	if err := s.ready(); err != nil {
		return 0, false, err
	}
	current, err := os.Lstat(old)
	if missing(err) {
		return 0, false, nil // retention removed it during the copy
	}
	if err != nil || !os.SameFile(info, current) {
		return 0, false, err
	}
	if gone, err := exists(s.gonePath(sha)); gone || err != nil {
		return 0, false, err // retention's tombstone must win
	}
	if path != target {
		if err := s.publish(sha, path); err != nil {
			return 0, false, err
		}
	} else if err := localfs.SyncParent(target); err != nil {
		return 0, false, err
	}
	if err := unlink(old); err != nil {
		return 0, false, err
	}
	return ref.SizeBytes, true, nil
}

func matchesBlob(ctx context.Context, path string, ref contract.FileRef) (bool, error) {
	f, err := os.Open(path)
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
	return err == nil && n == ref.SizeBytes && fmt.Sprintf("%x", h.Sum(nil)) == ref.SHA256, err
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
// the share is temporarily unavailable.
func (s *Store) lookupUpload(sha string) (uploadState, error) {
	err := s.ready()
	if err == nil {
		var st uploadState
		st, err = s.readUpload(sha)
		if err == nil {
			return st, nil
		}
	}
	if s.legacy != "" {
		if st, e := readUpload(s.legacy, sha); !missing(e) {
			return st, e
		}
	}
	return uploadState{}, err
}

// moveUpload runs under upload-writer ownership. Its state becomes visible
// after the acknowledged prefix is rewritten, synced and checked against
// the source's saved SHA-256 state. Any unacknowledged tail is discarded.
func (s *Store) moveUpload(sha string) error {
	if err := s.ready(); err != nil {
		return err
	}
	if s.legacy == "" {
		return nil
	}
	st, err := readUpload(s.legacy, sha)
	if missing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	old := uploadPath(s.legacy, sha)
	var dest string
	if have, err := s.readUpload(sha); err == nil {
		if have.Size != st.Size || have.Offset < st.Offset {
			return ErrIntegrity
		}
		dest = s.uploadPath(sha)
	} else if !missing(err) {
		return err
	} else if f, _, _, err := openBlob(s.root, sha, st.Size); err != nil {
		return err
	} else if f != nil {
		dest = f.Name()
		f.Close()
	}

	if dest != "" {
		if err := verifyPrefix(dest, st); err != nil {
			return err
		}
	} else {
		if err := s.copyUpload(old, st); err != nil {
			return err
		}
	}
	// The legacy state is removed first. The primary now has every byte
	// previously acknowledged, even if the old data unlink is interrupted.
	if err := unlink(old + ".state"); err != nil {
		return err
	}
	return unlink(old)
}

func (s *Store) copyUpload(old string, st uploadState) error {
	release, err := s.reserve(uint64(st.Size), "migration")
	if err != nil {
		return err
	}
	defer release()
	src, err := os.Open(old)
	if err != nil {
		return err
	}
	defer src.Close()
	tmp, err := os.CreateTemp(filepath.Join(s.root, "tmp"), "upload-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = io.CopyN(tmp, src, st.Offset)
	if err == nil {
		err = tmp.Sync()
	}
	err = errors.Join(err, tmp.Close())
	if err != nil {
		return err
	}
	if err := verifyPrefix(tmp.Name(), st); err != nil {
		return err
	}
	if err := localfs.RenameDurable(tmp.Name(), s.uploadPath(st.SHA256)); err != nil {
		return err
	}
	info, err := os.Stat(old + ".state")
	if err != nil {
		return err
	}
	if err := s.writeUpload(st); err != nil {
		return err
	}
	return os.Chtimes(s.statePath(st.SHA256), info.ModTime(), info.ModTime())
}

func verifyPrefix(path string, st uploadState) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyN(h, f, st.Offset); err != nil {
		return err
	}
	sum, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return err
	}
	if st.Offset > 0 && !bytes.Equal(sum, st.Sum) {
		return ErrIntegrity
	}
	return nil
}
