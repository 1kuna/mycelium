package files

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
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
func (h hub) fetch(ctx context.Context, m contract.ModelSnapshot, f sibling, dest string) error {
	size, digest := f.identity()
	sum := sha256.New()
	if f.LFS == nil {
		sum = sha1.New()
		fmt.Fprintf(sum, "blob %d\x00", size)
	}
	path := f.part
	if path == "" {
		path = dest
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	flags := os.O_RDWR | os.O_CREATE
	if f.offset == size {
		flags = os.O_RDONLY | os.O_CREATE
	}
	file, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return err
	}
	defer file.Close()
	if f.offset > 0 {
		if _, err := io.CopyN(sum, contextReader{ctx, file}, f.offset); err != nil {
			return err
		}
	}
	if f.offset < size {
		res, err := h.getRange(ctx, h.url(m.Repo, "resolve", m.Revision, f.Name), f.offset, size)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if f.offset > 0 && res.StatusCode == http.StatusOK {
			// A server can ignore Range. Discard its prefix without rewriting it.
			if _, err := io.CopyN(io.Discard, res.Body, f.offset); err != nil {
				return err
			}
		}
		dst := io.MultiWriter(drainingFile{newDrain(file, f.offset)}, sum)
		if p, _ := ctx.Value(progressKey{}).(*ModelProgress); p != nil {
			dst = io.MultiWriter(dst, p.current.Load())
		}
		n, err := io.CopyN(dst, landingReader{ctx, res.Body}, size-f.offset)
		h.moved.hub.Add(n)
		if err != nil {
			return fail("input_staging", "io_error", "", err)
		}
		var extra [1]byte
		if _, err := io.ReadFull(res.Body, extra[:]); err != io.EOF {
			if err != nil {
				return err
			}
			file.Close()
			os.Remove(path)
			return mismatch(ErrIntegrity)
		}
		if err := file.Sync(); err != nil {
			return err
		}
	}
	if hex.EncodeToString(sum.Sum(nil)) != digest {
		file.Close()
		os.Remove(path)
		return mismatch(ErrIntegrity)
	}
	if err := file.Close(); err != nil {
		return err
	}
	if f.part == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
		return err
	}
	return os.Link(path, dest)
}
