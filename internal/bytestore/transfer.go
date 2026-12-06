package bytestore

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// ChunkBytes is one upload request's body: small enough that a cut costs
// little, large enough that request latency does not dominate.
const ChunkBytes = 4 << 20

var (
	// ErrUploadMissing means the queue has neither the upload nor the blob.
	ErrUploadMissing = errors.New("upload session is missing")
	// ErrLocal marks a download that failed writing to the local disk.
	ErrLocal = errors.New("local download storage failed")
)

// Transfer moves files over a queue's file routes. Request carries one HTTP
// exchange with the caller's credential and attempt identity.
type Transfer struct {
	Request func(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error)
	Error   func(*http.Response, string) error
	// Accepted observes each offset the queue confirms durable.
	Accepted func(int64)
}

// Has reports whether the queue stores the exact bytes, restarting their
// retention window so a reference that follows finds them.
func (t Transfer) Has(ctx context.Context, ref Ref) (bool, error) {
	if ref.Validate() != nil {
		return false, errBadRef
	}
	res, err := t.Request(ctx, http.MethodHead, BlobPath+ref.SHA256, nil, nil)
	if err != nil {
		return false, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusGone {
		return false, nil
	}
	if res.StatusCode != http.StatusOK {
		return false, t.Error(res, "file unavailable")
	}
	if res.Header.Get("ETag") != strconv.Quote(ref.SHA256) || res.ContentLength != ref.SizeBytes {
		return false, ErrIntegrity
	}
	return true, nil
}

// Send uploads a file unless the queue already has it, resuming from the
// queue's accepted offset. It hashes exactly the bytes it sends, so a source
// that changed underneath fails with ErrIntegrity.
func (t Transfer) Send(ctx context.Context, file io.ReadSeeker, ref Ref, purpose string) error {
	if stored, err := t.Has(ctx, ref); err != nil || stored {
		return err
	}
	offset, err := t.open(ctx, ref, purpose)
	if errors.Is(err, ErrUploadMissing) {
		return t.confirm(ctx, ref) // Placed meanwhile: empty, or another sender finished.
	}
	if err != nil {
		return err
	}
	t.observe(offset)
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	source := &hashing{src: file, h: sha256.New()}
	if _, err := io.CopyN(io.Discard, source, offset); err != nil {
		return fmt.Errorf("upload source is shorter than the accepted offset: %w", ErrIntegrity)
	}
	// At least one PATCH: a full offset without a blob still needs the final
	// PATCH that places it, after a lost reply or a stop before placement.
	for sent := false; !sent || offset < ref.SizeBytes; sent = true {
		if offset, err = t.patch(ctx, ref, source, offset); err != nil {
			return err
		}
		t.observe(offset)
	}
	if _, err := io.Copy(io.Discard, source); err != nil {
		return err
	}
	if sumRef(source.h, source.n) != ref {
		return fmt.Errorf("upload source size or SHA-256 mismatch: %w", ErrIntegrity)
	}
	return t.confirm(ctx, ref)
}

// open declares the upload and returns the offset the queue already holds.
func (t Transfer) open(ctx context.Context, ref Ref, purpose string) (int64, error) {
	meta := "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256))
	if purpose != "" {
		meta += ",purpose " + base64.StdEncoding.EncodeToString([]byte(purpose))
	}
	created, err := t.Request(ctx, http.MethodPost, UploadPath, nil, map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Length": fmt.Sprint(ref.SizeBytes), "Upload-Metadata": meta})
	if err != nil {
		return 0, err
	}
	if err := t.drain(created, http.StatusCreated); err != nil {
		return 0, err
	}
	res, err := t.Request(ctx, http.MethodHead, UploadPath+ref.SHA256, nil, map[string]string{"Tus-Resumable": tusVersion})
	if err != nil {
		return 0, err
	}
	offset, offsetErr := strconv.ParseInt(res.Header.Get("Upload-Offset"), 10, 64)
	length, lengthErr := strconv.ParseInt(res.Header.Get("Upload-Length"), 10, 64)
	if err := t.drain(res, http.StatusOK); err != nil {
		return 0, err
	}
	if offsetErr != nil || lengthErr != nil || length != ref.SizeBytes || offset < 0 || offset > length {
		return 0, errors.New("invalid resumable upload offset/size")
	}
	return offset, nil
}

// patch sends the next chunk from source. A goroutine feeds the request body
// through a pipe, and the pipe is closed and the goroutine waited for before
// patch returns: net/http may read a body after the exchange ends, and the
// next chunk reads the same source.
func (t Transfer) patch(ctx context.Context, ref Ref, source io.Reader, offset int64) (int64, error) {
	n := min(ChunkBytes, ref.SizeBytes-offset)
	body, feed := io.Pipe()
	fed := make(chan struct{})
	go func() {
		_, err := io.CopyN(feed, source, n)
		feed.CloseWithError(err)
		close(fed)
	}()
	res, err := t.Request(ctx, http.MethodPatch, UploadPath+ref.SHA256, body, map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Offset": fmt.Sprint(offset), "Content-Type": tusContent})
	body.CloseWithError(io.ErrClosedPipe)
	<-fed
	if err != nil {
		return offset, err
	}
	next, parseErr := strconv.ParseInt(res.Header.Get("Upload-Offset"), 10, 64)
	if err := t.drain(res, http.StatusNoContent); err != nil {
		return offset, err
	}
	if parseErr != nil || next != offset+n {
		return offset, errors.New("invalid upload acknowledgement")
	}
	return next, nil
}

func (t Transfer) observe(offset int64) {
	if t.Accepted != nil {
		t.Accepted(offset)
	}
}

func (t Transfer) confirm(ctx context.Context, ref Ref) error {
	stored, err := t.Has(ctx, ref)
	if err != nil {
		return err
	}
	if !stored {
		return ErrUploadMissing
	}
	return nil
}

// drain consumes a reply, turning an unexpected status into the caller's
// error, marked missing or integrity when the queue says so.
func (t Transfer) drain(res *http.Response, want int) error {
	defer res.Body.Close()
	if res.StatusCode == want {
		_, err := io.Copy(io.Discard, res.Body)
		return err
	}
	failure := t.Error(res, "file transfer failed")
	if res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusGone {
		return errors.Join(ErrUploadMissing, failure)
	}
	if res.Header.Get("X-Myce-Error-Code") == replyMismatch.code {
		return errors.Join(ErrIntegrity, failure) // The source changed, or never held these bytes.
	}
	return failure
}

// hashing hashes and counts every byte read from the source.
type hashing struct {
	src io.Reader
	h   hash.Hash
	n   int64
}

func (r *hashing) Read(p []byte) (int, error) {
	n, err := r.src.Read(p)
	r.h.Write(p[:n])
	r.n += int64(n)
	return n, err
}

// Download writes a file to dest, continuing from bytes already there. The
// held prefix and the new bytes are verified together; a mismatch empties
// dest and fails with ErrIntegrity, so the next call starts clean.
func (t Transfer) Download(ctx context.Context, ref Ref, dest, endpoint string) (err error) {
	if ref.Validate() != nil {
		return errBadRef
	}
	if endpoint == "" {
		endpoint = BlobPath + ref.SHA256
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return err
	}
	if info, err := os.Lstat(dest); err == nil && !info.Mode().IsRegular() {
		return errors.New("download destination is a symlink or special file")
	}
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	held := info.Size()
	if held == ref.SizeBytes && held > 0 {
		if have, err := Identify(ctx, f); err != nil || have == ref {
			return err
		}
	}
	if held >= ref.SizeBytes && held > 0 {
		return errors.Join(ErrIntegrity, f.Truncate(0))
	}
	tag := strconv.Quote(ref.SHA256)
	headers := map[string]string{"If-Range": tag}
	if held > 0 {
		headers["Range"] = fmt.Sprintf("bytes=%d-", held)
	}
	res, err := t.Request(ctx, http.MethodGet, endpoint, nil, headers)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
		held = 0
	case http.StatusPartialContent:
		if res.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", held, ref.SizeBytes-1, ref.SizeBytes) {
			return errors.New("invalid download range")
		}
	default:
		return t.Error(res, "download failed")
	}
	if res.Header.Get("ETag") != tag || res.ContentLength != ref.SizeBytes-held {
		return ErrIntegrity
	}
	if held == 0 {
		if err := f.Truncate(0); err != nil {
			return err
		}
	}
	got, err := ResumeCopy(ctx, &diskWriter{f, held}, res.Body, ref.SizeBytes, io.NewSectionReader(f, 0, held), held)
	if err == nil {
		if syncErr := f.Sync(); syncErr != nil {
			err = fmt.Errorf("%w: %w", ErrLocal, syncErr)
		}
	}
	if err == nil && got != ref {
		err = errors.Join(ErrIntegrity, f.Truncate(0), f.Sync())
	}
	return err
}

// diskWriter writes at an advancing offset and marks its failures local, so
// a retry policy can tell a full disk from a cut connection.
type diskWriter struct {
	f  *os.File
	at int64
}

func (w *diskWriter) Write(p []byte) (int, error) {
	n, err := w.f.WriteAt(p, w.at)
	w.at += int64(n)
	if err != nil {
		return n, fmt.Errorf("%w: %w", ErrLocal, err)
	}
	return n, nil
}
