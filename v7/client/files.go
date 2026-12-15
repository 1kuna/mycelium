package client

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

// ChunkBytes is one tus PATCH. A lost reply costs at most one chunk.
const ChunkBytes = 8 << 20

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
	return files.PutProjectWheel(ctx, strings.TrimRight(c.base.String(), "/"), c.token, c.hc, project, f)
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

// Put uploads the open file f, from offset 0, unless the queue already
// holds it, resuming from the queue's accepted offset (tus 1.0). The queue
// verifies size and SHA-256 when the last byte arrives; Put then confirms
// the stored identity.
func (c *Client) Put(ctx context.Context, f *os.File) (contract.FileRef, error) {
	ref, err := identify(f)
	if err != nil {
		return ref, err
	}
	if ok, err := c.Has(ctx, ref); ok || err != nil {
		return ref, err
	}
	meta := "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256))
	tus := func(h http.Header) http.Header { h.Set("Tus-Resumable", "1.0.0"); return h }
	create := request{method: http.MethodPost, path: "/api/files/uploads/", replay: true, header: tus(http.Header{
		"Upload-Length": {strconv.FormatInt(ref.SizeBytes, 10)}, "Upload-Metadata": {meta}})}
	if err := c.do(ctx, create, nil); err != nil {
		return ref, err
	}
	endpoint := "/api/files/uploads/" + ref.SHA256
	buf := make([]byte, ChunkBytes)
	for published := false; !published; {
		var offset int64
		err := c.exchange(ctx, request{method: http.MethodHead, path: endpoint, replay: true, header: tus(http.Header{})}, func(r *http.Response) error {
			var perr error
			offset, perr = strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
			return perr
		})
		var api *contract.APIError
		if errors.As(err, &api) && api.Status == http.StatusNotFound {
			break // placed already: an empty file, a finished sender, or our last PATCH
		}
		if err != nil {
			return ref, err
		}
		n, err := f.ReadAt(buf[:min(int64(len(buf)), ref.SizeBytes-offset)], offset)
		if err != nil && err != io.EOF {
			return ref, err
		}
		patch := request{method: http.MethodPatch, path: endpoint, body: buf[:n], header: tus(http.Header{
			"Upload-Offset": {strconv.FormatInt(offset, 10)}, "Content-Type": {"application/offset+octet-stream"}})}
		err = c.do(ctx, patch, nil)
		if errors.As(err, &api) {
			switch api.Code {
			case "file_upload_not_found":
				// Another sender may have placed this digest since our HEAD.
				// Require the same verified identity as a successful final PATCH.
				published = true
				continue
			case "file_upload_offset_mismatch":
				continue // another sender advanced the shared session; reread its offset
			}
		}
		if err != nil && (errors.As(err, &api) || ctx.Err() != nil) {
			return ref, err
		}
		// The PATCH carrying the last byte places the file; a lost reply
		// re-reads the offset and continues from there.
		published = err == nil && offset+int64(n) == ref.SizeBytes
	}
	if ok, err := c.Has(ctx, ref); !ok || err != nil {
		return ref, errors.Join(err, errors.New("upload finished but the queue does not hold the verified file"))
	}
	return ref, nil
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
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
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
	r := request{method: http.MethodGet, path: path, replay: true, stream: true, header: http.Header{}}
	err = c.exchange(ctx, r, func(resp *http.Response) error {
		if have > 0 {
			want := fmt.Sprintf("bytes %d-%d/%d", have, ref.SizeBytes-1, ref.SizeBytes)
			if resp.StatusCode != http.StatusPartialContent || resp.Header.Get("Content-Range") != want {
				return errors.New("queue returned an invalid download resume range")
			}
		}
		n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(resp.Body, ref.SizeBytes-have+1))
		have += n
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
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), dest)
}

func verify(h hash.Hash, n int64, ref contract.FileRef) error {
	if got := hex.EncodeToString(h.Sum(nil)); n != ref.SizeBytes || got != ref.SHA256 {
		return fmt.Errorf("download verification failed: got %d bytes sha256 %s, want %d bytes sha256 %s", n, got, ref.SizeBytes, ref.SHA256)
	}
	return nil
}
