package jobfiles

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	"mycelium/internal/filestore"
)

const blobPath = "/api/files/blobs/"
const transferChunk = 4 << 20

// Transfer uses the existing queue transport for owner redirects, observation
// windows and file attempt headers. It owns the application-level byte protocol.
type Transfer struct {
	Request        func(context.Context, string, string, io.Reader, map[string]string, int64) (*http.Response, error)
	Error          func(*http.Response, string) error
	CreateWithBody bool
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
			return false, filestore.ErrIntegrity
		}
		return true, nil
	case http.StatusNotFound, http.StatusGone:
		return false, nil
	default:
		return false, t.Error(response, "file unavailable")
	}
}

// Send retries from the server's acknowledged offset. Any error is safe to
// retry with the same source and claim. A failed final response can already
// have committed the blob; the next HEAD reconciles that case.
func (t Transfer) Send(ctx context.Context, source *os.File, ref Ref, purpose string) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	actual, err := filestore.IdentifyOpen(ctx, source)
	if err != nil {
		return err
	}
	if actual != ref {
		return filestore.ErrIntegrity
	}
	if !t.CreateWithBody || ref.SizeBytes > transferChunk {
		if present, err := t.Has(ctx, ref, purpose); err != nil || present {
			return err
		}
	}
	meta := "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256))
	if purpose != "" {
		meta += ",purpose " + base64.StdEncoding.EncodeToString([]byte(purpose))
	}
	create := map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Length": strconv.FormatInt(ref.SizeBytes, 10),
		"Upload-Metadata": meta,
	}
	var body io.Reader
	if t.CreateWithBody && ref.SizeBytes <= transferChunk {
		create["Content-Type"] = tusContent
		body = io.NewSectionReader(source, 0, ref.SizeBytes)
	}
	response, err := t.Request(ctx, http.MethodPost, uploadPath, body, create, ref.SizeBytes)
	if err != nil {
		return err
	}
	initialOffset := response.Header.Get("Upload-Offset")
	if err := t.expect(response, http.StatusCreated); err != nil {
		return err
	}
	if initialOffset == strconv.FormatInt(ref.SizeBytes, 10) {
		return nil
	}
	if present, err := t.Has(ctx, ref, purpose); err != nil || present {
		return err
	}
	endpoint := uploadPath + ref.SHA256
	response, err = t.Request(ctx, http.MethodHead, endpoint, nil, map[string]string{"Tus-Resumable": tusVersion}, ref.SizeBytes)
	if err != nil {
		return err
	}
	offset, parseErr := strconv.ParseInt(response.Header.Get("Upload-Offset"), 10, 64)
	size, sizeErr := strconv.ParseInt(response.Header.Get("Upload-Length"), 10, 64)
	if err := t.expect(response, http.StatusOK); err != nil {
		return err
	}
	if parseErr != nil || sizeErr != nil || size != ref.SizeBytes || offset < 0 || offset > ref.SizeBytes {
		return errors.New("invalid upload acknowledgement")
	}
	for {
		n := min(transferChunk, ref.SizeBytes-offset)
		headers := map[string]string{
			"Tus-Resumable": tusVersion, "Upload-Offset": strconv.FormatInt(offset, 10),
			"Content-Type": tusContent,
		}
		response, err = t.Request(ctx, http.MethodPatch, endpoint, io.NewSectionReader(source, offset, n), headers, ref.SizeBytes)
		if err != nil {
			return err
		}
		next, parseErr := strconv.ParseInt(response.Header.Get("Upload-Offset"), 10, 64)
		if err := t.expect(response, http.StatusNoContent); err != nil {
			return err
		}
		if parseErr != nil || next != offset+n {
			return errors.New("invalid upload acknowledgement")
		}
		offset = next
		if offset == ref.SizeBytes {
			break
		}
	}
	present, err := t.Has(ctx, ref, purpose)
	if err == nil && !present {
		err = errors.New("upload finished without a verified blob")
	}
	return err
}

func (t Transfer) expect(r *http.Response, status int) error {
	defer r.Body.Close()
	if r.StatusCode != status {
		return t.Error(r, "file transfer failed")
	}
	return nil
}

func expectedTag(ref Ref) string { return `"` + ref.SHA256 + `"` }

// Download verifies the retained prefix and the new stream together. A queue
// can answer a range with a full response only when its digest still matches.
func (t Transfer) Download(ctx context.Context, ref Ref, dest, endpoint string) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	if endpoint == "" {
		endpoint = blobPath + ref.SHA256
	}
	parent := filepath.Dir(dest)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	f, err := root.OpenFile(filepath.Base(dest), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > ref.SizeBytes {
		return filestore.ErrIntegrity
	}
	offset := info.Size()
	if offset == ref.SizeBytes && offset != 0 {
		actual, err := filestore.IdentifyOpen(ctx, f)
		if err != nil {
			return err
		}
		if actual == ref {
			return nil
		}
		// The prefix is a disposable private transfer file. A verified full
		// response may repair it; a missing source leaves it for inspection.
		offset = 0
	}
	tag := expectedTag(ref)
	headers := map[string]string{"If-Range": tag}
	if offset != 0 {
		headers["Range"] = fmt.Sprintf("bytes=%d-", offset)
	}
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
		return filestore.ErrIntegrity
	}
	if offset == 0 {
		if err := f.Truncate(0); err != nil {
			return err
		}
	}
	actual, err := filestore.ResumeCopy(ctx, io.NewOffsetWriter(f, offset), response.Body, ref.SizeBytes,
		io.NewSectionReader(f, 0, offset), offset)
	if err == nil && actual != ref {
		// Never acknowledge this prefix; a retry fetches the whole identity.
		return errors.Join(filestore.ErrIntegrity, f.Truncate(0), f.Sync())
	}
	return errors.Join(err, f.Sync())
}
