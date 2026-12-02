package jobfiles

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
	"strconv"
	"sync"
)

const VerifiedUploadHeader = "X-Myce-Verified-Upload"

type UploadProgress struct {
	ReadThrough     int64
	ConfirmedOffset *int64
}

type UploadOption struct {
	Stream       bool
	ProbePurpose string
	Progress     func(UploadProgress)
	Acknowledge  func(int64) // Observes each server-confirmed tus offset as it arrives.
	BodyProgress func()
	Retryable    func(error) bool
}

var ErrUploadMissing = errors.New("upload session is missing")

// Send reconciles against verified content or the last accepted offset. It
// hashes the exact bytes read by HTTP, including after a lost acknowledgement.
func (t Transfer) Send(ctx context.Context, file io.ReadSeeker, ref Ref, purpose string, options ...UploadOption) (result error) {
	if err := ref.Validate(); err != nil {
		return err
	}
	var mode UploadOption
	if len(options) != 0 {
		mode = options[0]
	}
	var progress UploadProgress
	acknowledge := func(offset int64) {
		progress.ConfirmedOffset = &offset
		if mode.Acknowledge != nil {
			mode.Acknowledge(offset)
		}
	}
	if mode.Progress != nil {
		defer func() { mode.Progress(progress) }()
	}
	source := &uploadSource{ctx: ctx, reader: file, digest: sha256.New(), expected: ref.SizeBytes}
	probePurpose := mode.ProbePurpose
	if probePurpose == "" {
		probePurpose = purpose
	}
	probe := func() (bool, error) {
		ok, err := t.Has(ctx, ref, probePurpose)
		if ok {
			progress.ConfirmedOffset = &ref.SizeBytes
		}
		return ok, err
	}
	defer func() {
		missing := errors.Is(result, ErrUploadMissing)
		if result == nil || missing || mode.Retryable != nil && mode.Retryable(result) {
			if err := source.verify(ref); err != nil {
				result = err
				return
			}
		}
		if missing {
			ok, err := probe()
			if ok || err != nil {
				result = err
			}
		}
	}()
	small := t.CreateWithBody && ref.SizeBytes <= transferChunk
	if !small {
		if present, err := probe(); err != nil || present {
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
	if small {
		if err := source.start(0); err != nil {
			return err
		}
		create["Content-Type"] = tusContent
		body = &uploadBody{reader: io.LimitReader(source, ref.SizeBytes), progress: mode.BodyProgress}
	}
	response, err := t.sendRequest(ctx, http.MethodPost, uploadPath, body, create, ref.SizeBytes)
	if err != nil {
		return err
	}
	initialOffset := response.Header.Get("Upload-Offset")
	if err := t.expect(response, http.StatusCreated); err != nil {
		return err
	}
	if initialOffset != "" {
		offset, err := strconv.ParseInt(initialOffset, 10, 64)
		if err != nil || offset < 0 || offset > ref.SizeBytes {
			return errors.New("invalid upload acknowledgement")
		}
		if offset == ref.SizeBytes {
			progress.ConfirmedOffset = &offset
			return nil
		}
	}
	if small {
		if err := source.verify(ref); err != nil {
			return err
		}
		source = &uploadSource{ctx: ctx, reader: file, digest: sha256.New(), expected: ref.SizeBytes}
	}
	if present, err := probe(); err != nil || present {
		return err
	}
	endpoint := uploadPath + ref.SHA256
	offset, err := t.Offset(ctx, endpoint, ref.SizeBytes)
	if err != nil {
		return err
	}
	acknowledge(offset)
	if err := source.start(offset); err != nil {
		return err
	}
	for {
		n := min(transferChunk, ref.SizeBytes-offset)
		if mode.Stream {
			n = ref.SizeBytes - offset
		}
		headers := map[string]string{
			"Tus-Resumable": tusVersion, "Upload-Offset": strconv.FormatInt(offset, 10),
			"Content-Type": tusContent,
		}
		body := &uploadBody{reader: io.LimitReader(source, n), progress: mode.BodyProgress}
		response, err = t.sendRequest(ctx, http.MethodPatch, endpoint, body, headers, ref.SizeBytes)
		if source.size > offset {
			progress.ReadThrough = source.size
		}
		if err != nil {
			return err
		}
		next, parseErr := strconv.ParseInt(response.Header.Get("Upload-Offset"), 10, 64)
		verified := response.Header.Get(VerifiedUploadHeader)
		if err := t.expect(response, http.StatusNoContent); err != nil {
			return err
		}
		if parseErr != nil || next != offset+n {
			return errors.New("invalid upload acknowledgement")
		}
		offset = next
		acknowledge(offset)
		if offset == ref.SizeBytes {
			if mode.Stream && verified == ref.SHA256 {
				return nil
			}
			break
		}
	}
	present, err := probe()
	if err == nil && !present {
		err = ErrUploadMissing
	}
	return err
}

func (t Transfer) sendRequest(ctx context.Context, method, path string, body io.Reader, headers map[string]string, size int64) (*http.Response, error) {
	if body, ok := body.(*uploadBody); ok {
		defer body.Close()
	}
	return t.Request(ctx, method, path, body, headers, size)
}

func (t Transfer) Offset(ctx context.Context, endpoint string, length int64) (int64, error) {
	response, err := t.Request(ctx, http.MethodHead, endpoint, nil, map[string]string{"Tus-Resumable": tusVersion}, length)
	if err != nil {
		return 0, err
	}
	offset, offsetErr := strconv.ParseInt(response.Header.Get("Upload-Offset"), 10, 64)
	size, sizeErr := strconv.ParseInt(response.Header.Get("Upload-Length"), 10, 64)
	if err := t.expect(response, http.StatusOK); err != nil {
		return 0, err
	}
	if offsetErr != nil || sizeErr != nil || size != length || offset < 0 || offset > size {
		return 0, errors.New("invalid resumable upload offset/size")
	}
	return offset, nil
}

func (t Transfer) expect(r *http.Response, status int) error {
	defer r.Body.Close()
	if r.StatusCode != status {
		err := t.Error(r, "file transfer failed")
		if r.StatusCode == http.StatusNotFound || r.StatusCode == http.StatusGone {
			return errors.Join(ErrUploadMissing, err)
		}
		return err
	}
	_, err := io.Copy(io.Discard, r.Body)
	return err
}

// One attempt hashes its resumed prefix and the exact bytes read by HTTP. After
// uploadBody.Close fences late transport reads, verify consumes any unread tail
// (including unexpected growth). This is client I/O, never queue-mutex work.
type uploadSource struct {
	ctx      context.Context
	reader   io.ReadSeeker
	digest   hash.Hash
	size     int64
	expected int64
	short    bool
	started  bool
}

func (s *uploadSource) Read(p []byte) (int, error) {
	n, err := io.ReadFull(contextReader{s.ctx, s.reader}, p)
	_, _ = s.digest.Write(p[:n])
	s.size += int64(n)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		s.short = s.short || s.size < s.expected
		err = io.EOF
	}
	return n, err
}

func (s *uploadSource) start(offset int64) error {
	if _, err := s.reader.Seek(0, io.SeekStart); err != nil {
		return err
	}
	s.started = true
	if _, err := io.CopyN(io.Discard, s, offset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("upload source size or SHA-256 mismatch: %w", ErrIntegrity)
		}
		return err
	}
	return nil
}

func (s *uploadSource) verify(ref Ref) error {
	if !s.started {
		if err := s.start(0); err != nil {
			return err
		}
	}
	if _, err := io.Copy(io.Discard, s); err != nil {
		return err
	}
	if s.short || s.size != ref.SizeBytes || hex.EncodeToString(s.digest.Sum(nil)) != ref.SHA256 {
		return fmt.Errorf("upload source size or SHA-256 mismatch: %w", ErrIntegrity)
	}
	return nil
}

// net/http may close a request body asynchronously after RoundTrip returns.
// Fence reads so the next attempt can safely seek the same open source handle.
type uploadBody struct {
	mu       sync.Mutex
	reader   io.Reader
	progress func()
}

func (b *uploadBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reader == nil {
		return 0, io.EOF
	}
	n, err := b.reader.Read(p)
	if n > 0 && b.progress != nil {
		b.progress()
	}
	return n, err
}
func (b *uploadBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reader = nil
	return nil
}
