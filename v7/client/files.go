package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/dustin/go-humanize"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

var _ contract.Transfer = (*Client)(nil)

// Identify hashes a local regular file.
func Identify(path string) (contract.FileRef, error) {
	f, err := os.Open(path)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer f.Close()
	return identify(f)
}

// identify hashes f from offset 0.
func identify(f io.ReaderAt) (contract.FileRef, error) {
	h := sha256.New()
	n, err := io.Copy(h, io.NewSectionReader(f, 0, math.MaxInt64))
	return contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: n}, err
}

// PutProjectWheel saves a wheel in the project's package store.
func (c *Client) PutProjectWheel(ctx context.Context, project, path string) (contract.FileRef, error) {
	f, err := os.Open(path)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer f.Close()
	return files.PutProjectWheel(ctx, strings.TrimRight(c.base.String(), "/"), c.token, c.hc, project, f, c.saySlowed)
}

// PutPath uploads the local file at path (Put).
func (c *Client) PutPath(ctx context.Context, path string) (contract.FileRef, error) {
	f, err := os.Open(path)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer f.Close()
	return c.Put(ctx, f)
}

// Put uploads the open file using the same progress watch and verified
// offset recovery as worker transfers.
func (c *Client) Put(ctx context.Context, f *os.File) (contract.FileRef, error) {
	return files.Upload(ctx, c.base.String(), c.token, c.hc, f, c.say, c.saySlowed)
}

// ReuseFiles returns the subset whose retention the queue renewed together.
func (c *Client) ReuseFiles(ctx context.Context, refs []contract.FileRef) ([]contract.FileRef, error) {
	var reused []contract.FileRef
	err := c.Call(ctx, http.MethodPost, strings.TrimPrefix(contract.RouteReuseFiles, "POST "), refs, &reused)
	return reused, err
}

// Has reports whether the queue holds exactly these bytes.
func (c *Client) Has(ctx context.Context, ref contract.FileRef) (bool, error) {
	var ok bool
	err := c.exchange(ctx, request{method: http.MethodHead, path: "/api/files/blobs/" + ref.SHA256, replay: true}, func(r *http.Response) error {
		ok = r.ContentLength == ref.SizeBytes && r.Header.Get("ETag") == `"`+ref.SHA256+`"`
		if !ok {
			return errors.New("stored file identity mismatch")
		}
		return nil
	})
	var api *contract.APIError
	if errors.As(err, &api) && (api.Status == http.StatusNotFound ||
		(api.Status == http.StatusGone && api.Code == contract.CodeResultExpired)) {
		return false, nil
	}
	return ok, err
}

// Get downloads ref to dest, resuming with Range after a broken stream, and
// publishes dest only after its size and SHA-256 verify.
func (c *Client) Get(ctx context.Context, ref contract.FileRef, dest string) error {
	return c.GetPath(ctx, "/api/files/blobs/"+ref.SHA256, ref, dest)
}

// GetPath is Get from another route that serves verified bytes.
func (c *Client) GetPath(ctx context.Context, path string, ref contract.FileRef, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".myce-get-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	h := sha256.New()
	var have int64
	download := downloadProgress{size: ref.SizeBytes}
	r := request{method: http.MethodGet, path: path, replay: true, header: http.Header{}, download: &download}
	err = c.exchange(ctx, r, func(resp *http.Response) error {
		if have > 0 {
			want := fmt.Sprintf("bytes %d-%d/%d", have, ref.SizeBytes-1, ref.SizeBytes)
			if resp.StatusCode != http.StatusPartialContent || resp.Header.Get("Content-Range") != want {
				return errors.New("queue returned an invalid download resume range")
			}
		}
		n, err := io.Copy(io.MultiWriter(tmp, h, &download), io.LimitReader(resp.Body, ref.SizeBytes-have+1))
		have += n
		if have == ref.SizeBytes && errors.Is(err, io.ErrUnexpectedEOF) {
			// The connection can lose its HTTP terminator after yielding
			// every byte. The digest below still has to verify.
			return nil
		}
		if have > 0 && have < ref.SizeBytes {
			r.header.Set("Range", fmt.Sprintf("bytes=%d-", have))
		}
		return err
	})
	if err != nil {
		return err
	}
	if err := verify(h, have, ref); err != nil {
		return err
	}
	if ref.Executable {
		if err := tmp.Chmod(0o700); err != nil {
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), dest)
}

type downloadProgress struct {
	size  int64
	bytes atomic.Int64
}

func (d *downloadProgress) amount(n int64) string {
	return humanize.Bytes(uint64(min(n, d.size))) + " of " + humanize.Bytes(uint64(d.size))
}

func (d *downloadProgress) Write(p []byte) (int, error) {
	d.bytes.Add(int64(len(p)))
	return len(p), nil
}

func verify(h hash.Hash, n int64, ref contract.FileRef) error {
	if got := hex.EncodeToString(h.Sum(nil)); n != ref.SizeBytes || got != ref.SHA256 {
		return fmt.Errorf("download verification failed: got %d bytes sha256 %s, want %d bytes sha256 %s", n, got, ref.SizeBytes, ref.SHA256)
	}
	return nil
}
