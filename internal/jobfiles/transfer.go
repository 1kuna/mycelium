package jobfiles

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
)

const blobPath = "/api/files/blobs/"
const transferChunk = 4 << 20

// Transfer uses the existing queue transport for owner redirects, observation
// windows and file attempt headers. It owns the application-level byte protocol.
type Transfer struct {
	Request        func(context.Context, string, string, io.Reader, map[string]string, int64) (*http.Response, error)
	Error          func(*http.Response, string) error
	CreateWithBody bool
	DownloadHooks  DownloadHooks
}

func (t Transfer) Has(ctx context.Context, ref Ref, purpose string) (present bool, err error) {
	if err := ref.Validate(); err != nil {
		return false, err
	}
	headers := map[string]string{}
	if purpose != "" {
		headers["X-Myce-Upload-Purpose"] = purpose
	}
	response, err := t.Request(ctx, http.MethodHead, blobPath+ref.SHA256, nil, headers, ref.SizeBytes)
	if err != nil {
		return false, err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		if response.ContentLength != ref.SizeBytes || response.Header.Get("ETag") != expectedTag(ref) {
			return false, ErrIntegrity
		}
		return true, nil
	case http.StatusNotFound, http.StatusGone:
		return false, nil
	default:
		return false, t.Error(response, "file unavailable")
	}
}

func expectedTag(ref Ref) string { return `"` + ref.SHA256 + `"` }

type DownloadHooks struct {
	Stage  func(string) func(error)
	Offset func(int64)
	Read   func(io.Reader) io.Reader
	Write  func(io.Writer) io.Writer
	Sync   func(func() error) error
}

func (h DownloadHooks) stage(name string) func(error) {
	if h.Stage != nil {
		return h.Stage(name)
	}
	return func(error) {}
}

// Download verifies the retained prefix and the new stream together. A queue
// can answer a range with a full response only when its digest still matches.
func (t Transfer) Download(ctx context.Context, ref Ref, dest, endpoint string) (result error) {
	if err := ref.Validate(); err != nil {
		return err
	}
	if endpoint == "" {
		endpoint = blobPath + ref.SHA256
	}
	h := t.DownloadHooks
	finish := h.stage("prepare")
	defer func() { finish(result) }()
	parent := filepath.Dir(dest)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	finish(nil)
	finish = h.stage("open")
	name := filepath.Base(dest)
	if info, err := root.Lstat(name); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return errors.New("download destination is a symlink")
	}
	f, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, f.Close()) }()
	finish(nil)
	finish = h.stage("stat")
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > ref.SizeBytes {
		return ErrIntegrity
	}
	offset := info.Size()
	finish(nil)
	finish = func(error) {}
	if offset == ref.SizeBytes && offset != 0 {
		finish = h.stage("verify")
		actual, err := IdentifyOpen(ctx, f)
		if err != nil {
			return err
		}
		if actual == ref {
			return nil
		}
		return ErrIntegrity
	}
	tag := expectedTag(ref)
	headers := map[string]string{"If-Range": tag}
	if offset != 0 {
		headers["Range"] = fmt.Sprintf("bytes=%d-", offset)
	}
	finish = h.stage("headers")
	response, err := t.Request(ctx, http.MethodGet, endpoint, nil, headers, ref.SizeBytes)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		offset = 0
	case http.StatusPartialContent:
		want := fmt.Sprintf("bytes %d-%d/%d", offset, ref.SizeBytes-1, ref.SizeBytes)
		if offset == 0 || response.Header.Get("Content-Range") != want {
			return errors.New("invalid download range")
		}
	default:
		return t.Error(response, "download failed")
	}
	if response.Header.Get("ETag") != tag || response.ContentLength != ref.SizeBytes-offset {
		return ErrIntegrity
	}
	finish(nil)
	finish = h.stage("write")
	if offset == 0 {
		if err := f.Truncate(0); err != nil {
			return err
		}
	}
	if h.Offset != nil {
		h.Offset(offset)
	}
	var src io.Reader = response.Body
	var dst io.Writer = io.NewOffsetWriter(f, offset)
	if h.Read != nil {
		src = h.Read(src)
	}
	if h.Write != nil {
		dst = h.Write(dst)
	}
	actual, copyErr := ResumeCopy(ctx, dst, src, ref.SizeBytes, io.NewSectionReader(f, 0, offset), offset)
	finish(copyErr)
	finish = h.stage("sync")
	sync := f.Sync
	if h.Sync != nil {
		sync = func() error { return h.Sync(f.Sync) }
	}
	if err := errors.Join(copyErr, sync()); err != nil {
		return err
	}
	finish(nil)
	finish = h.stage("verify")
	if actual != ref {
		return errors.Join(ErrIntegrity, f.Truncate(0), sync())
	}
	return nil
}
