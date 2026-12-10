package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/localfs"
)

const uploadsRestored = "file-store.uploads-restored"

// RestoreUploads enables the one-time handback from the former NAS-primary
// release. Until complete, the queue cannot safely publish any upload offset.
func (c *ColdTier) RestoreUploads() error {
	restored, err := exists(filepath.Join(c.hot.root, uploadsRestored))
	c.hot.restoring.Store(!restored)
	return err
}

func (c *ColdTier) restoreUploads(ctx context.Context) error {
	if !c.hot.restoring.Load() {
		return nil
	}
	root, err := c.open()
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open("uploads")
	if err != nil {
		return err
	}
	entries, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		sha, state := strings.CutSuffix(entry.Name(), ".state")
		if state && validSHA(sha) {
			if err := c.restoreUpload(ctx, root, sha); err != nil {
				return fmt.Errorf("restore upload %s: %w", sha, err)
			}
		}
	}
	if err := c.restoreExpiry(ctx, root); err != nil {
		return err
	}
	if err := writeAtomic(filepath.Join(c.hot.root, uploadsRestored), nil); err != nil {
		return err
	}
	c.hot.restoring.Store(false)
	return nil
}

// Import the old store's expiry markers before cold reads start relying
// exclusively on local ones. Existing hot bytes take precedence.
func (c *ColdTier) restoreExpiry(ctx context.Context, cold *os.Root) error {
	return fs.WalkDir(cold.FS(), "blobs", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		sha, expired := strings.CutSuffix(entry.Name(), ".expired")
		if !expired || !validSHA(sha) || filepath.ToSlash(blobPath("", sha))+".expired" != path {
			return nil
		}
		s := c.hot
		lock := s.placement(sha)
		lock.Lock()
		defer lock.Unlock()
		present, err := exists(s.blobPath(sha))
		if present || err != nil {
			return err
		}
		if err := s.makeShard(sha); err != nil {
			return err
		}
		return writeAtomic(s.gonePath(sha), nil)
	})
}

func (c *ColdTier) restoreUpload(ctx context.Context, root *os.Root, sha string) error {
	path := uploadPath("", sha)
	f, err := root.Open(path + ".state")
	if err != nil {
		return err
	}
	info, err := f.Stat()
	var data []byte
	if err == nil {
		data, err = io.ReadAll(io.LimitReader(f, 4096))
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	st, err := decodeUpload(data, sha)
	if err != nil {
		return err
	}
	local, err := c.hot.readUpload(sha)
	hasLocal := err == nil
	if err != nil && !missing(err) {
		return err
	}
	if hasLocal && st.Size != local.Size {
		return ErrIntegrity
	}

	if hasLocal && local.Offset >= st.Offset {
		// Keep the larger durable local prefix only when the NAS state
		// agrees with the corresponding bytes. Check both saved hashes.
		localFile, err := os.Open(c.hot.uploadPath(sha))
		if missing(err) && local.Offset == local.Size {
			localFile, err = os.Open(c.hot.blobPath(sha))
		}
		if err != nil {
			return err
		}
		defer localFile.Close()
		if err := matchUploadPrefix(ctx, localFile, st, local); err != nil {
			return err
		}
	} else {
		src, err := root.Open(path)
		if missing(err) && st.Offset == st.Size {
			// Old publication could move the data before removing the session.
			src, err = root.Open(blobPath("", sha))
		}
		if err != nil {
			return err
		}
		defer src.Close()

		release, err := c.hot.reserve(uint64(st.Size), "upload_restore")
		if err != nil {
			return err
		}
		defer release()
		tmp, err := os.CreateTemp(filepath.Join(c.hot.root, "tmp"), "upload-restore-")
		if err != nil {
			return err
		}
		defer os.Remove(tmp.Name())
		prefix := st
		if hasLocal {
			prefix = local
		}
		err = matchUploadPrefix(ctx, io.TeeReader(src, tmp), prefix, st)
		if err == nil {
			err = tmp.Sync()
		}
		if err := errors.Join(err, tmp.Close()); err != nil {
			return err
		}
		if err := localfs.RenameDurable(tmp.Name(), c.hot.uploadPath(sha)); err != nil {
			return err
		}
		if err := writeAtomicAt(c.hot.statePath(sha), data, info.ModTime()); err != nil {
			return err
		}
	}

	// A restart can safely ignore the old session once its state is gone:
	// the local data and state were both persisted before this unlink.
	if err := root.Remove(path + ".state"); err != nil && !missing(err) {
		return err
	}
	if err := root.Remove(path); err != nil && !missing(err) {
		return err
	}
	return nil
}

func matchUploadPrefix(ctx context.Context, src io.Reader, short, long uploadState) error {
	h := sha256.New()
	src = contextReader{ctx, src}
	var offset int64
	for _, st := range []uploadState{short, long} {
		_, err := io.CopyN(h, src, st.Offset-offset)
		offset = st.Offset
		if err != nil {
			return err
		}
		if st.Offset > 0 {
			sum, err := h.(encoding.BinaryMarshaler).MarshalBinary()
			if err != nil {
				return err
			}
			if !bytes.Equal(sum, st.Sum) {
				return ErrIntegrity
			}
		}
	}
	return nil
}
