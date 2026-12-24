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
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/localfs"
)

const uploadsRestored = "file-store.uploads-restored"

// RestoreUploads enables the one-time handback from the former NAS-primary
// release. The maintenance pass discovers and fences its outstanding digests.
func (c *ColdTier) RestoreUploads() error {
	restored, err := exists(filepath.Join(c.hot.root, uploadsRestored))
	c.restoring.Store(!restored)
	return err
}

// Keep recovery independent of a long or stalled demotion. Retry when an
// individual demotion frees space, or on the usual maintenance cadence.
func (c *ColdTier) runUploadRestoration(ctx context.Context) {
	for ctx.Err() == nil {
		err := c.restoreUploads(ctx)
		if err == nil || ctx.Err() != nil {
			return
		}
		log.Printf("queue: upload restoration deferred: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-c.reclaimed:
		case <-c.clock.After(time.Minute):
		}
	}
}

func (c *ColdTier) restoreUploads(ctx context.Context) error {
	if !c.restoring.Load() {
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
	sessions := make(map[string]struct{})
	for _, entry := range entries {
		sha, state := strings.CutSuffix(entry.Name(), ".state")
		if state && validSHA(sha) {
			c.uploads.Store(sha, struct{}{})
			sessions[sha] = struct{}{}
		}
	}
	c.uploads.Range(func(key, _ any) bool {
		if _, found := sessions[key.(string)]; !found {
			c.uploads.Delete(key)
		}
		return true
	})
	var errs []error
	for sha := range sessions {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A request may have started before the first census. Wait for
		// its writer to settle before comparing or replacing local state.
		ctx, release, busy := c.hot.tryWriter(ctx, sha, false)
		if busy != nil {
			errs = append(errs, fmt.Errorf("restore upload %s: %w", sha, unavailable()))
			continue
		}
		err := c.restoreUpload(ctx, root, sha)
		release()
		if err != nil {
			errs = append(errs, fmt.Errorf("restore upload %s: %w", sha, err))
		} else {
			c.uploads.Delete(sha)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if err := c.restoreExpiry(ctx, root); err != nil {
		return err
	}
	if err := writeAtomic(filepath.Join(c.hot.root, uploadsRestored), nil); err != nil {
		return err
	}
	c.restoring.Store(false)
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
		if _, busy := c.mutations.LoadOrStore(sha, struct{}{}); busy {
			return unavailable()
		}
		defer c.mutations.Delete(sha)
		// A replacement repair could already have removed this entry
		// after WalkDir read the directory.
		if _, err := cold.Lstat(path); missing(err) {
			return nil
		} else if err != nil {
			return err
		}
		s := c.hot
		lock := s.placement(sha)
		lock.Lock()
		defer lock.Unlock()
		present, err := exists(s.blobPath(sha))
		if present || err != nil {
			return err
		}
		// A row with its bytes on the share outranks an old marker. A
		// queue restored onto an empty disk imports these again.
		if ref, indexed, err := c.index.IndexedFile(sha); err != nil {
			return err
		} else if indexed {
			f, _, err := openColdBlob(cold, sha, ref.SizeBytes)
			if f != nil {
				return f.Close()
			}
			if err != nil {
				return err
			}
		}
		if err := s.makeShard(sha); err != nil {
			return err
		}
		return writeAtomic(s.gonePath(sha), nil)
	})
}

func (c *ColdTier) restoreUpload(ctx context.Context, root *os.Root, sha string) error {
	path := uploadPath("", sha)
	complete, err := c.completedUpload(root, sha)
	if err != nil {
		return err
	}
	if complete {
		if err := removeUpload(root.Remove, path); err != nil {
			return err
		}
		log.Printf("queue: discarded legacy upload session for completed blob %s", sha)
		return nil
	}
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
		if err := c.keepLocalPrefix(ctx, st, local); err != nil {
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

		// Pending bytes of this same, locked session already count
		// toward admission. Reserve the rest for the replacement.
		need := st.Size
		if hasLocal {
			need -= local.Size - local.Offset
		}
		release, err := c.hot.reserve(uint64(need), "upload_restore")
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
		err = matchUploadPrefix(io.TeeReader(c.budget.reader(ctx, src), tmp), prefix, st)
		if err == nil {
			err = tmp.Sync()
		}
		if err := errors.Join(err, tmp.Close()); err != nil {
			return err
		}
		if err := localfs.RenameDurable(tmp.Name(), c.hot.uploadPath(sha)); err != nil {
			return err
		}
		if err := c.hot.writeUploadAt(st, info.ModTime()); err != nil {
			return err
		}
	}

	// A restart can safely ignore the old session once its state is gone:
	// the local data and state were both persisted before this unlink.
	return removeUpload(root.Remove, path)
}

func (c *ColdTier) completedUpload(root *os.Root, sha string) (bool, error) {
	ref, indexed, err := c.index.IndexedFile(sha)
	if err != nil || !indexed {
		return false, err
	}
	f, _, expired, err := c.hot.openLocal(sha, ref.SizeBytes)
	if f == nil && !expired && err == nil {
		// Retention can leave an index row while it removes the bytes.
		// A missing copy must not cause us to discard a resumable prefix.
		f, _, err = openColdBlob(root, sha, ref.SizeBytes)
	}
	if f != nil {
		return true, f.Close()
	}
	return false, err
}

// keepLocalPrefix validates the retained prefix and drops any bytes written
// after its last durable offset. A completed upload may already be a blob.
func (c *ColdTier) keepLocalPrefix(ctx context.Context, nas, local uploadState) error {
	f, err := os.OpenFile(c.hot.uploadPath(local.SHA256), os.O_RDWR, 0)
	if missing(err) && local.Offset == local.Size {
		blob, err := os.Open(c.hot.blobPath(local.SHA256))
		if err != nil {
			return err
		}
		defer blob.Close()
		return matchUploadPrefix(c.budget.reader(ctx, blob), nas, local)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err := matchUploadPrefix(c.budget.reader(ctx, f), nas, local); err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil || info.Size() == local.Offset {
		return err
	}
	if err := f.Truncate(local.Offset); err != nil {
		return err
	}
	return f.Sync()
}

func matchUploadPrefix(src io.Reader, short, long uploadState) error {
	h := sha256.New()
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
