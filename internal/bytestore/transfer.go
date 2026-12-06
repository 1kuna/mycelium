package bytestore

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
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
	if err := ref.Validate(); err != nil {
		return false, err
	}
	response, err := t.Request(ctx, http.MethodHead, BlobPath+ref.SHA256, nil, nil)
	if err != nil {
		return false, err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		if response.ContentLength != ref.SizeBytes || response.Header.Get("ETag") != `"`+ref.SHA256+`"` {
			return false, ErrIntegrity
		}
		return true, nil
	case http.StatusNotFound, http.StatusGone:
		return false, nil
	}
	return false, t.Error(response, "file unavailable")
}

// Send uploads a file unless the queue already has it, resuming from the
// queue's accepted offset. It hashes exactly the bytes it sends, so a source
// that changed underneath fails with ErrIntegrity.
func (t Transfer) Send(ctx context.Context, file io.ReadSeeker, ref Ref, purpose string) error {
	if present, err := t.Has(ctx, ref); err != nil || present {
		return err
	}
	meta := "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256))
	if purpose != "" {
		meta += ",purpose " + base64.StdEncoding.EncodeToString([]byte(purpose))
	}
	response, err := t.Request(ctx, http.MethodPost, UploadPath, nil, map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Length": strconv.FormatInt(ref.SizeBytes, 10), "Upload-Metadata": meta})
	if err == nil {
		err = t.expect(response, http.StatusCreated)
	}
	if err != nil {
		return err
	}
	endpoint := UploadPath + ref.SHA256
	offset, err := t.offset(ctx, endpoint, ref.SizeBytes)
	if errors.Is(err, ErrUploadMissing) {
		return t.confirm(ctx, ref) // Placed already: empty, or a concurrent sender finished.
	}
	if err != nil {
		return err
	}
	t.accepted(offset)
	source := &hashingReader{src: file, digest: sha256.New()}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := io.CopyN(io.Discard, source, offset); err != nil {
		return fmt.Errorf("upload source is shorter than the accepted offset: %w", ErrIntegrity)
	}
	// Send at least once: a full offset without a blob still needs the final
	// PATCH that places it, after a lost reply or a queue stop before placement.
	for first := true; first || offset < ref.SizeBytes; first = false {
		n := min(ChunkBytes, ref.SizeBytes-offset)
		body := &fencedBody{src: io.LimitReader(source, n)}
		response, err := t.Request(ctx, http.MethodPatch, endpoint, body, map[string]string{
			"Tus-Resumable": tusVersion, "Upload-Offset": strconv.FormatInt(offset, 10), "Content-Type": tusContent})
		body.close()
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
		t.accepted(offset)
	}
	if _, err := io.Copy(io.Discard, source); err != nil {
		return err
	}
	if source.size != ref.SizeBytes || hex.EncodeToString(source.digest.Sum(nil)) != ref.SHA256 {
		return fmt.Errorf("upload source size or SHA-256 mismatch: %w", ErrIntegrity)
	}
	return t.confirm(ctx, ref)
}

func (t Transfer) accepted(offset int64) {
	if t.Accepted != nil {
		t.Accepted(offset)
	}
}

func (t Transfer) confirm(ctx context.Context, ref Ref) error {
	present, err := t.Has(ctx, ref)
	if err == nil && !present {
		err = ErrUploadMissing
	}
	return err
}

func (t Transfer) offset(ctx context.Context, endpoint string, size int64) (int64, error) {
	response, err := t.Request(ctx, http.MethodHead, endpoint, nil, map[string]string{"Tus-Resumable": tusVersion})
	if err != nil {
		return 0, err
	}
	offset, offsetErr := strconv.ParseInt(response.Header.Get("Upload-Offset"), 10, 64)
	length, lengthErr := strconv.ParseInt(response.Header.Get("Upload-Length"), 10, 64)
	if err := t.expect(response, http.StatusOK); err != nil {
		return 0, err
	}
	if offsetErr != nil || lengthErr != nil || length != size || offset < 0 || offset > size {
		return 0, errors.New("invalid resumable upload offset/size")
	}
	return offset, nil
}

func (t Transfer) expect(r *http.Response, status int) error {
	defer r.Body.Close()
	if r.StatusCode == status {
		_, err := io.Copy(io.Discard, r.Body)
		return err
	}
	err := t.Error(r, "file transfer failed")
	switch {
	case r.StatusCode == http.StatusNotFound || r.StatusCode == http.StatusGone:
		return errors.Join(ErrUploadMissing, err)
	case r.Header.Get("X-Myce-Error-Code") == "file_upload_integrity":
		return errors.Join(ErrIntegrity, err) // The source changed or never had these bytes.
	}
	return err
}

// hashingReader hashes every byte read from the file, from its start.
type hashingReader struct {
	src    io.Reader
	digest hash.Hash
	size   int64
}

func (r *hashingReader) Read(p []byte) (int, error) {
	n, err := r.src.Read(p)
	r.digest.Write(p[:n])
	r.size += int64(n)
	return n, err
}

// fencedBody stops reads once its request returns: net/http may still read a
// body after RoundTrip, and the next request seeks the same source.
type fencedBody struct {
	mu  sync.Mutex
	src io.Reader
}

func (b *fencedBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.src == nil {
		return 0, io.EOF
	}
	return b.src.Read(p)
}

func (b *fencedBody) close() {
	b.mu.Lock()
	b.src = nil
	b.mu.Unlock()
}

// Download writes a file to dest, continuing from bytes already there. The
// held prefix and the new bytes are verified together; a mismatch empties
// dest and fails with ErrIntegrity, so the next call starts clean.
func (t Transfer) Download(ctx context.Context, ref Ref, dest, endpoint string) (err error) {
	if err := ref.Validate(); err != nil {
		return err
	}
	if endpoint == "" {
		endpoint = BlobPath + ref.SHA256
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return err
	}
	if st, err := os.Lstat(dest); err == nil && !st.Mode().IsRegular() {
		return errors.New("download destination is a symlink or special file")
	}
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	offset := st.Size()
	switch {
	case offset > ref.SizeBytes:
		return errors.Join(ErrIntegrity, f.Truncate(0))
	case offset == ref.SizeBytes && offset != 0:
		if actual, err := Identify(ctx, f); err != nil || actual == ref {
			return err
		}
		return errors.Join(ErrIntegrity, f.Truncate(0))
	}
	tag := `"` + ref.SHA256 + `"`
	headers := map[string]string{"If-Range": tag}
	if offset != 0 {
		headers["Range"] = fmt.Sprintf("bytes=%d-", offset)
	}
	response, err := t.Request(ctx, http.MethodGet, endpoint, nil, headers)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		offset = 0
	case http.StatusPartialContent:
		if response.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", offset, ref.SizeBytes-1, ref.SizeBytes) {
			return errors.New("invalid download range")
		}
	default:
		return t.Error(response, "download failed")
	}
	if response.Header.Get("ETag") != tag || response.ContentLength != ref.SizeBytes-offset {
		return ErrIntegrity
	}
	if offset == 0 {
		if err := f.Truncate(0); err != nil {
			return err
		}
	}
	actual, err := ResumeCopy(ctx, localWriter{io.NewOffsetWriter(f, offset)}, response.Body, ref.SizeBytes, io.NewSectionReader(f, 0, offset), offset)
	if err == nil {
		if err = f.Sync(); err != nil {
			err = fmt.Errorf("%w: %w", ErrLocal, err)
		}
	}
	if err == nil && actual != ref {
		err = errors.Join(ErrIntegrity, f.Truncate(0), f.Sync())
	}
	return err
}

type localWriter struct{ io.Writer }

func (w localWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err != nil {
		err = fmt.Errorf("%w: %w", ErrLocal, err)
	}
	return n, err
}
