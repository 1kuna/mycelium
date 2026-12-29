package files

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

// ModelProgress lets a worker sample the current transfer without disk I/O.
type ModelProgress struct{ current atomic.Pointer[download] }
type progressKey struct{}
type download struct {
	start        time.Time
	saved, total uint64
	received     atomic.Uint64
}

func (p *ModelProgress) Track(ctx context.Context) context.Context {
	return context.WithValue(ctx, progressKey{}, p)
}

func (p *ModelProgress) Report(f *contract.InputFetch) {
	if p == nil {
		return
	}
	if d := p.current.Load(); d != nil {
		n := d.received.Load()
		f.Total, f.Done = d.total, min(d.total, d.saved+n)
		if n > 0 {
			f.ETA = time.Duration(float64(time.Since(d.start)) * float64(f.Total-f.Done) / float64(n))
		}
	}
}

func (d *download) Write(b []byte) (int, error) { d.received.Add(uint64(len(b))); return len(b), nil }

func (f sibling) identity() (int64, string) {
	if f.LFS != nil {
		return f.LFS.Size, f.LFS.SHA256
	}
	return f.Size, f.BlobID
}

// Only verified files are linked into the fresh tree. Even complete parts
// are hashed again after a restart. The tree lock serializes all writers.
func (h hub) fetch(ctx context.Context, m contract.ModelSnapshot, f sibling, dest string, sharing *modelSharing, peer source) (contract.FileRef, error) {
	size, digest := f.identity()
	path := f.part
	if path == "" {
		path = dest
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return contract.FileRef{}, err
	}
	flags := os.O_RDWR | os.O_CREATE
	if f.offset == size {
		flags = os.O_RDONLY | os.O_CREATE
	}
	file, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer file.Close()
	discard := func(err error) (contract.FileRef, error) {
		file.Close()
		return contract.FileRef{}, errors.Join(err, removeModelPart(path))
	}

	sums := newModelHashes(f)
	if f.offset > 0 {
		if _, err := io.CopyN(sums, contextReader{ctx, file}, f.offset); err != nil {
			return discard(err)
		}
	}
	var progress *download
	if p, _ := ctx.Value(progressKey{}).(*ModelProgress); p != nil {
		progress = p.current.Load()
	}
	if peer.peer != nil && f.offset == 0 && size > 0 {
		if res, ref, done, err := sharing.get(ctx, peer, f); err == nil {
			before := landingOf(ctx).at()
			n, err := copyModel(ctx, res, file, sums, progress, 0, size)
			done()
			h.moved.peer.Add(n)
			if isModelWriteError(err) {
				return discard(err)
			}
			if err != nil || sums.digest() != digest || sums.sha256() != ref.SHA256 {
				if err := file.Truncate(0); err != nil {
					return discard(err)
				}
				if _, err := file.Seek(0, io.SeekStart); err != nil {
					return discard(err)
				}
				landingOf(ctx).to(before)
				if progress != nil {
					progress.received.Add(-uint64(n))
				}
				sums = newModelHashes(f)
			} else {
				f.offset = size
			}
		}
	}

	raw := h.url(m.Repo, "resolve", m.Revision, f.Name)
	var retry pace
	for tries := 0; f.offset < size; tries++ {
		res, err := h.getRange(ctx, raw, f.offset, size)
		n := int64(0)
		if err == nil {
			n, err = copyModel(ctx, res, file, sums, progress, f.offset, size)
			res.Body.Close()
			f.offset += n
		}
		h.moved.hub.Add(n)
		if err == nil {
			break
		}
		if errors.Is(err, ErrIntegrity) || isModelWriteError(err) {
			return discard(err)
		}
		if n > 0 {
			// Keep the prefix on a dropped connection, even across runs.
			if err := file.Sync(); err != nil {
				return discard(err)
			}
		}
		if ctx.Err() != nil {
			return contract.FileRef{}, ctx.Err()
		}
		if tries == 2 || !modelRetryable(err) {
			return contract.FileRef{}, err
		}
		if err := retry.wait(ctx, err); err != nil {
			return contract.FileRef{}, err
		}
	}
	ref := contract.FileRef{SHA256: sums.sha256(), SizeBytes: size}
	if sums.digest() != digest {
		return discard(mismatch(ErrIntegrity))
	}
	if flags&os.O_RDWR != 0 {
		if err := file.Sync(); err != nil {
			return discard(err)
		}
	}
	if err := file.Close(); err != nil {
		return discard(err)
	}
	if f.part != "" {
		if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
			return contract.FileRef{}, err
		}
		if err := os.Link(path, dest); err != nil {
			return contract.FileRef{}, err
		}
	}
	return ref, nil
}

func removeModelPart(path string) error {
	err := os.Remove(path)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

type modelHashes struct {
	sha hash.Hash
	git hash.Hash
}

func newModelHashes(f sibling) modelHashes {
	sums := modelHashes{sha: sha256.New()}
	if f.LFS == nil {
		sums.git = sha1.New()
		fmt.Fprintf(sums.git, "blob %d\x00", f.Size)
	}
	return sums
}

func (s modelHashes) Write(b []byte) (int, error) {
	if s.git != nil {
		s.git.Write(b)
	}
	return s.sha.Write(b)
}

func (s modelHashes) sha256() string { return hex.EncodeToString(s.sha.Sum(nil)) }

func (s modelHashes) digest() string {
	if s.git != nil {
		return hex.EncodeToString(s.git.Sum(nil))
	}
	return s.sha256()
}

type modelWriteError struct{ error }

func (e modelWriteError) Unwrap() error { return e.error }

func isModelWriteError(err error) bool {
	var write modelWriteError
	return errors.As(err, &write)
}

type modelWriter struct {
	dst      drainingFile
	sums     modelHashes
	progress *download
	landing  *landing
}

func (w modelWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	w.sums.Write(p[:n])
	w.landing.add(n)
	if w.progress != nil {
		w.progress.Write(p[:n])
	}
	if err != nil {
		err = modelWriteError{err}
	}
	return n, err
}

func copyModel(ctx context.Context, res *http.Response, file *os.File, sums modelHashes, progress *download, offset, size int64) (int64, error) {
	body := contextReader{ctx, res.Body}
	whole := res.StatusCode == http.StatusOK
	remaining := size - offset
	if whole && offset > 0 {
		// A server can ignore Range. Append only after its prefix matches
		// the bytes on disk, without rewriting those bytes.
		prefix := sha256.New()
		if _, err := io.CopyN(prefix, body, offset); err != nil {
			return 0, fail("input_staging", "io_error", "", err)
		}
		if hex.EncodeToString(prefix.Sum(nil)) != sums.sha256() {
			return 0, mismatch(ErrIntegrity)
		}
	}
	w := modelWriter{drainingFile{newDrain(file, offset)}, sums, progress, landingOf(ctx)}
	n, err := io.CopyN(w, body, remaining)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return n, fail("input_staging", "io_error", "", err)
	}
	var extra [1]byte
	if _, err := io.ReadFull(body, extra[:]); err != io.EOF {
		if err == nil {
			return n, mismatch(ErrIntegrity)
		}
		// A broken response whose length was implicit cannot prove EOF.
		// The model identity still validates the exact bytes received.
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			return n, err
		}
	}
	return n, nil
}

func modelRetryable(err error) bool {
	var response *contract.APIError
	var netErr net.Error
	return errors.As(err, &response) && retryable(response) ||
		errors.As(err, &netErr) || errors.Is(err, io.ErrUnexpectedEOF)
}
