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
	start               time.Time
	saved, total        uint64
	received, discarded atomic.Uint64
}

func (p *ModelProgress) Track(ctx context.Context) context.Context {
	return context.WithValue(ctx, progressKey{}, p)
}

func (p *ModelProgress) Report(f *contract.InputFetch) {
	if p == nil {
		return
	}
	if d := p.current.Load(); d != nil {
		discarded := d.discarded.Load()
		n := d.received.Load()
		f.Total, f.Done = d.total, min(d.total, d.saved+n-discarded)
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
func (h hub) fetch(ctx context.Context, m contract.ModelSnapshot, f sibling, dest string, sharing *modelSharing, peer *source) (contract.FileRef, error) {
	size, digest := f.identity()
	path := f.part
	if path == "" {
		path = dest
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return contract.FileRef{}, err
	}
	wrote := f.offset < size
	flags := os.O_RDWR | os.O_CREATE
	if !wrote {
		flags = os.O_RDONLY | os.O_CREATE
	}
	file, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer func() { file.Close() }()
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
	raw := h.url(m.Repo, "resolve", m.Revision, f.Name)
	before := landingOf(ctx).at()
	reset := func() error {
		file.Close()
		if err := removeModelPart(path); err != nil {
			return err
		}
		replacement, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0644)
		if err != nil {
			return err
		}
		file = replacement
		landingOf(ctx).to(before)
		if progress != nil {
			progress.discarded.Add(uint64(f.offset))
		}
		f.offset, sums, wrote = 0, newModelHashes(f), true
		return nil
	}
	if peer.peer != nil && f.offset == 0 && size > 0 {
		n, ref, err := h.copyPeer(ctx, sharing, *peer, f, file, sums, progress, size)
		f.offset = n
		if isModelWriteError(err) {
			return discard(err)
		}
		if n == size && (sums.digest() != digest || sums.sha256() != ref.SHA256) {
			err = mismatch(ErrIntegrity)
		}
		if err != nil {
			*peer = source{} // don't pay for the same failed peer on each file
			if errors.Is(err, ErrIntegrity) {
				if err := reset(); err != nil {
					return discard(err)
				}
			} else if n > 0 {
				if err := file.Sync(); err != nil {
					return discard(err)
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return contract.FileRef{}, err
	}
	finish := func() error {
		if err := h.copyHub(ctx, raw, file, sums, progress, &f.offset, size); err != nil {
			return err
		}
		if sums.digest() != digest {
			return mismatch(ErrIntegrity)
		}
		return nil
	}
	resuming := f.offset > 0
	err = finish()
	if errors.Is(err, ErrIntegrity) && resuming {
		// The part may predate this attempt. Retry once without its bytes.
		if err := reset(); err != nil {
			return discard(err)
		}
		err = finish()
	}
	if err != nil {
		if errors.Is(err, ErrIntegrity) || isModelWriteError(err) {
			return discard(err)
		}
		return contract.FileRef{}, err
	}
	ref := contract.FileRef{SHA256: sums.sha256(), SizeBytes: size}
	if wrote {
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

func (h hub) copyHub(ctx context.Context, raw string, file *os.File, sums modelHashes, progress *download, offset *int64, size int64) error {
	var retry pace
	empty := 0
	for *offset < size {
		before := *offset
		res, err := h.getRange(ctx, raw, *offset, size)
		if err == nil {
			n, copyErr := copyModel(ctx, res, file, sums, progress, *offset, size)
			res.Body.Close()
			h.moved.hub.Add(n)
			*offset += n
			err = copyErr
			if n > 0 && err != nil && !errors.Is(err, ErrIntegrity) && !isModelWriteError(err) {
				// Keep a prefix with known writeback status across attempts.
				if err := file.Sync(); err != nil {
					return modelWriteError{err}
				}
			}
		}
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrIntegrity) || isModelWriteError(err) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !modelRetryable(err) {
			return err
		}
		// Short fragments still make progress, but retrying them immediately
		// can issue thousands of requests and flushes for very little data.
		switch n := *offset - before; {
		case n >= 16<<10:
			empty, retry.failures = 0, 0
			continue
		case n > 0:
			empty = 0
		default:
			empty++
			if empty == 3 {
				return err
			}
		}
		if err := retry.wait(ctx, err); err != nil {
			return err
		}
	}
	return nil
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

// A response can break with any transport error, including net/http's
// unexported HTTP/2 stream reset. Local writes and bad content are separate.
type modelReadError struct{ error }

func (e modelReadError) Unwrap() error { return e.error }

func copyModel(ctx context.Context, res *http.Response, file *os.File, sums modelHashes, progress *download, offset, size int64) (int64, error) {
	body := contextReader{ctx, res.Body}
	whole := res.StatusCode == http.StatusOK
	remaining := size - offset
	if whole && offset > 0 {
		// A server can ignore Range. Append only after its prefix matches
		// the bytes on disk, without rewriting those bytes.
		prefix := sha256.New()
		if _, err := io.CopyN(prefix, body, offset); err != nil {
			return 0, fail("input_staging", "io_error", "", modelReadError{err})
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
		if !isModelWriteError(err) {
			err = modelReadError{err}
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
	var read modelReadError
	if errors.Is(err, errStalled) || isModelWriteError(err) || errors.Is(err, ErrIntegrity) {
		return false
	}
	return errors.As(err, &response) && retryable(response) ||
		errors.As(err, &netErr) || errors.As(err, &read) || errors.Is(err, io.ErrUnexpectedEOF)
}
