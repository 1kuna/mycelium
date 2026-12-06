package myce

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/bytestore"
)

type fileTransferState uint8

const (
	fileTransferPending fileTransferState = iota + 1
	fileTransferFailed
	fileTransferRefused
	fileStoreResume
)

// Only explicit store decisions are refusals. A resumable exchange recovers
// by checking the blob and the accepted offset.
func classifyFileStoreResponse(status int, code string) fileTransferState {
	switch code {
	case "status_unavailable", "request_capacity_unavailable", "queue_stopping", "shared_file_store_unready", "shared_queue_control_retry", "file_blob_unavailable":
		if status == http.StatusServiceUnavailable {
			return fileStoreResume
		}
	case "file_upload_interrupted", "file_upload_locked", "file_upload_not_found", "file_upload_offset_mismatch":
		return fileStoreResume
	case "checkpoint_mirror_pending", "request_stale":
		return fileTransferPending
	case "file_store_capacity", "file_store_unavailable", "file_input_claim_required",
		"input_blob_missing", "input_blob_corrupt", "input_blob_unavailable",
		"file_upload_unavailable", "file_upload_conflict", "file_upload_integrity", "file_upload_invalid",
		"file_upload_method_unsupported", "file_upload_version_unsupported", "file_upload_size_exceeded",
		"checkpoint_mirror_unavailable", "result_expired", "authentication_required", "job_spec_invalid", "request_invalid", "request_budget_invalid":
		return fileTransferRefused
	}
	return 0
}

// fileStoreSpaceRefusal reports a refusal that freeing store space relieves.
func fileStoreSpaceRefusal(err error) bool {
	var he *HTTPError
	return errors.As(err, &he) && he.Code == "file_store_capacity"
}

func fileTransferError(res *http.Response, message string, now time.Time) error {
	// HEAD has no body; older queues may send the code only in JSON.
	var body struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&body) != nil {
		body.Code, body.Error = "", ""
	}
	code := cmp.Or(body.Code, res.Header.Get("X-Myce-Error-Code"))
	if classifyFileStoreResponse(res.StatusCode, code) == fileTransferRefused {
		message = cmp.Or(body.Error, rejectionMessages[code], message)
	}
	if !publicErrorCode(code) && code != "request_failed" {
		code = ""
	}
	return &HTTPError{Status: res.StatusCode, Code: code, Message: message, RetryAfter: retryAfter(res.Header.Get("Retry-After"), now)}
}

// File transfers have no whole-request deadline, since files have no size
// bound. A connection fails when no byte moves for the idle window: by
// default RFC 6298's 60-second maximum retransmission timeout, past which TCP
// has itself given up. A queue placing a large upload sends 102 responses.
var (
	errFileTransferStalled = errors.New("file transfer stalled")
	errFileTransferDial    = errors.New("file transfer dial failed")
	errFileTransferLocal   = bytestore.ErrLocal
)

const (
	fileTransferIdle    = 60 * time.Second
	fileUploadChunkSize = bytestore.ChunkBytes
)

func (c Client) fileIdle() time.Duration { return cmp.Or(c.transferIdle, fileTransferIdle) }

type idleConn struct {
	net.Conn
	idle time.Duration
}

func (c idleConn) Read(p []byte) (int, error) {
	_ = c.SetReadDeadline(time.Now().Add(c.idle))
	n, err := c.Conn.Read(p)
	return n, c.stalled(err)
}

func (c idleConn) Write(p []byte) (int, error) {
	_ = c.SetWriteDeadline(time.Now().Add(c.idle))
	n, err := c.Conn.Write(p)
	return n, c.stalled(err)
}

func (c idleConn) stalled(err error) error {
	if timeout := net.Error(nil); errors.As(err, &timeout) && timeout.Timeout() {
		return fmt.Errorf("%w: no network progress for %s", errFileTransferStalled, c.idle)
	}
	return err
}

// fileHTTP is the caller's client with an idle check on every connection.
func (c Client) fileHTTP() *http.Client {
	hc := http.Client{}
	if c.HTTP != nil {
		hc = *c.HTTP
	}
	hc.Timeout = 0
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	base, ok := hc.Transport.(*http.Transport)
	if hc.Transport == nil {
		base, ok = clientTransport, true
	}
	if !ok {
		return &hc // A test or custom transport owns its connections.
	}
	transport, idle := base.Clone(), c.fileIdle()
	dial := transport.DialContext
	if dial == nil {
		dial = (&net.Dialer{Timeout: idle, KeepAlive: 30 * time.Second}).DialContext
	}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errFileTransferDial, err)
		}
		return idleConn{conn, idle}, nil
	}
	transport.ResponseHeaderTimeout = 0
	hc.Transport = transport
	return &hc
}

// fileRequest sends one file exchange with the caller's credential and the
// attempt or submission it belongs to. Reads use the shared retry policy;
// upload writes reconcile their own offsets.
func (c Client) fileRequest(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error) {
	defer c.publication.request(c.clock(), method, path)()
	if c.singleAttempt || !idempotentRead(method, path) || body != nil {
		return c.fileRequestOnce(ctx, method, path, body, headers)
	}
	var response *http.Response
	err := c.retryWithin(ctx, func(ctx context.Context, one Client) error {
		var err error
		if response, err = one.fileRequestOnce(ctx, method, path, nil, headers); err != nil || !retryReadStatus(response.StatusCode) {
			return err
		}
		failure := fileTransferError(response, "file read failed", c.clock().Now())
		response.Body.Close()
		response = nil
		return failure
	}, RetryStatusRead, nil)
	return response, err
}

func (c Client) fileRequestOnce(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error) {
	c = c.queueRequestClient()
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, body)
	if err != nil {
		return nil, err
	}
	fileStoreSubmissionHeaders(ctx, req)
	req.Header.Set("Authorization", "Bearer "+c.Token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if method == http.MethodPatch {
		// Ask for progress while a large final upload is placed.
		req.Header.Set("X-Myce-Upload-Progress", (c.fileIdle() / 4).String())
		req.Header.Set("X-Myce-Upload-Finalizing", "1")
	}
	response, err := c.doQueueRequest(c.fileHTTP(), req, idempotentRead(method, path))
	if err != nil {
		return nil, fmt.Errorf("file transfer connection failed: %w", err)
	}
	return response, nil
}

func (c Client) transfer() bytestore.Transfer {
	return bytestore.Transfer{
		Request: c.fileRequest,
		Error:   func(r *http.Response, message string) error { return fileTransferError(r, message, c.clock().Now()) },
	}
}

// PreflightFileStore asks the queue whether a manifest fits before uploading it.
func (c Client) PreflightFileStore(ctx context.Context, files FileManifest) error {
	return c.Call(ctx, http.MethodPost, "/api/files/preflight", files, nil)
}

func (c Client) HasFile(ctx context.Context, ref FileRef) (err error) {
	done := stagingMeasure(ctx, stageBlobHead)
	defer func() { done(err) }()
	present, err := c.transfer().Has(ctx, ref)
	if err == nil && !present {
		err = &HTTPError{Status: http.StatusNotFound, Message: "file unavailable"}
	}
	if err == nil {
		c.publication.confirm(ref)
	}
	return err
}

func (c Client) UploadFile(ctx context.Context, path string, ref FileRef) error {
	return c.uploadFile(ctx, path, ref, "")
}

// UploadJobInput uploads a submission's input file.
func (c Client) UploadJobInput(ctx context.Context, path string, ref FileRef) error {
	return c.uploadFile(ctx, path, ref, jobInputUploadPurpose)
}

// UploadJobInputFile uploads from a handle the caller owns, without reopening
// a pathname. Its bytes must still be ref.
func (c Client) UploadJobInputFile(ctx context.Context, f *os.File, ref FileRef) error {
	if actual, err := bytestore.Identify(ctx, f); err != nil || actual != ref {
		return cmp.Or(err, errors.New("file changed before upload"))
	}
	return c.uploadFileReader(ctx, f, ref, jobInputUploadPurpose)
}

func (c Client) uploadFile(ctx context.Context, path string, ref FileRef, purpose string) error {
	if err := verifyFile(ctx, path, ref); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	return c.uploadFileReader(ctx, f, ref, purpose)
}

// uploadFileReader sends a file, resuming after a cut connection from the
// queue's durable offset until the owner's context ends.
func (c Client) uploadFileReader(ctx context.Context, f io.ReadSeeker, ref FileRef, purpose string) error {
	if s, ok := ctx.Value(fileStoreSubmissionKey{}).(Spec); ok && ctx.Value(fileStoreAttemptKey{}) == nil {
		// Earlier queues may require a claim for each input.
		var claim struct {
			ID string `json:"id"`
		}
		if err := c.Call(ctx, http.MethodPost, "/api/files/input-claims", map[string]any{"project": s.Project, "class": s.Class, "file": ref}, &claim); err != nil {
			return err
		}
		ctx = context.WithValue(ctx, fileInputClaimKey{}, claim.ID)
	}
	transfer := c.transfer()
	report, _ := ctx.Value(jobInputUploadProgressKey{}).(func(JobInputUploadProgress))
	transfer.Accepted = func(offset int64) {
		c.publication.acceptOffset(ref, offset, c.clock().Now())
		if report != nil {
			report(JobInputUploadProgress{ReadThrough: offset, ConfirmedOffset: &offset})
		}
	}
	var backoff retryBackoff
	for {
		if err := c.ownerError(ctx); err != nil {
			return err
		}
		started := c.clock().Now()
		err := transfer.Send(ctx, f, ref, purpose)
		if err == nil {
			c.publication.confirm(ref)
		}
		if err == nil || c.singleAttempt || !retryTransient(err) {
			return err
		}
		c.publication.failed(err)
		if stopped := c.pause(ctx, backoff.next(err, c.clock().Now().Sub(started), c.Jitter)); stopped != nil {
			return &clientRetryStopped{err, stopped}
		}
	}
}

// A resumable upload also probes the blob and its accepted offset with HEAD.
func retryFileUpload(err error) bool { return retryTransient(err) || retryFileRead(err) }

func retryFileRead(err error) bool {
	var local *fs.PathError
	return !errors.Is(err, errFileTransferLocal) && !errors.As(err, &local) && RetryStatusRead(err)
}

func (c Client) DownloadFile(ctx context.Context, ref FileRef, dest string) error {
	return c.downloadFile(ctx, ref, dest, bytestore.BlobPath+ref.SHA256)
}

func (c Client) downloadFile(ctx context.Context, ref FileRef, dest, endpoint string) (err error) {
	traceSharedFile(ctx, ref)
	defer func() { err = tracedSharedError(ctx, err) }()
	done := stagingMeasure(ctx, stageDownload)
	defer func() { done(err) }()
	if c.singleAttempt {
		return c.transfer().Download(ctx, ref, dest, endpoint)
	}
	return c.retryWithin(ctx, func(ctx context.Context, one Client) error {
		return one.transfer().Download(ctx, ref, dest, endpoint)
	}, retryFileRead, nil)
}

// JobInputUploadProgress separates local reads from the latest offset the
// queue confirmed durable. A nil offset means none was observed yet.
type JobInputUploadProgress struct {
	ReadThrough     int64
	ConfirmedOffset *int64
}

type jobInputUploadProgressKey struct{}

// WithJobInputUploadProgress reports each offset the queue accepts.
func WithJobInputUploadProgress(ctx context.Context, report func(JobInputUploadProgress)) context.Context {
	return context.WithValue(ctx, jobInputUploadProgressKey{}, report)
}

type StagedInput struct {
	Path, Name string
	Ref        FileRef
	Shared     bool
}

type InputImportProgress struct {
	Phase, Input string
	Started      time.Time
	Transfer     *InputImportTransfer
	Shared       bool
}

type InputImportTransfer struct {
	SizeBytes       int64  `json:"size_bytes"`
	ReadThrough     int64  `json:"read_through_bytes"`
	ConfirmedOffset *int64 `json:"confirmed_offset_bytes,omitempty"`
}

func (t *InputImportTransfer) observe(p JobInputUploadProgress) {
	t.ReadThrough = max(t.ReadThrough, p.ReadThrough)
	if p.ConfirmedOffset != nil {
		t.ConfirmedOffset = p.ConfirmedOffset
	}
}

// ImportStagedInputs preflights a submission, then uploads its inputs,
// retrying only the incomplete ones.
func (c Client) ImportStagedInputs(ctx context.Context, spec Spec, inputs map[string]StagedInput, names string, retry func(InputImportProgress, error, time.Duration)) (InputImportProgress, error) {
	ctx = WithFileStoreSubmission(ctx, spec)
	progress := InputImportProgress{Phase: "preflight", Input: names, Started: time.Now()}
	for _, input := range inputs {
		progress.Shared = progress.Shared || input.Shared
	}
	preflighted, uploaded, current := false, map[string]bool{}, ""
	err := c.retryOperation(ctx, func(ctx context.Context, one Client) error {
		if !preflighted {
			if err := one.PreflightFileStore(ctx, spec.StoredInputFiles()); err != nil {
				return err
			}
			preflighted = true
		}
		for name, input := range inputs {
			if uploaded[name] {
				continue
			}
			if progress.Transfer == nil || current != name {
				current = name
				progress = InputImportProgress{Phase: "upload", Input: input.Name, Started: time.Now(), Shared: input.Shared,
					Transfer: &InputImportTransfer{SizeBytes: input.Ref.SizeBytes}}
			}
			if err := one.UploadJobInput(WithJobInputUploadProgress(ctx, progress.Transfer.observe), input.Path, input.Ref); err != nil {
				return err
			}
			uploaded[name] = true
		}
		return nil
	}, func(err error) bool {
		if !preflighted {
			return RetryStatusRead(err)
		}
		return retryFileUpload(err)
	}, func(cause error, delay time.Duration) {
		if retry != nil {
			retry(progress, cause, delay)
		}
	})
	return progress, err
}

// StageLocalInputs uploads the mappings declared from folder and replaces
// them with content IDs.
func (c Client) StageLocalInputs(ctx context.Context, spec *Spec, folder string) error {
	if len(spec.Files) > 0 {
		return errors.New("files-from cannot be combined with files")
	}
	resolved, err := filepath.EvalSymlinks(folder)
	if err == nil {
		resolved, err = filepath.Abs(resolved)
	}
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(resolved)
	if err != nil {
		return err
	}
	defer root.Close()
	ctx = WithFileStoreSubmission(ctx, *spec)
	files := FileManifest{}
	for name, source := range spec.Inputs {
		if filepath.IsAbs(source) {
			return errors.New("input source must be relative")
		}
		target, err := filepath.EvalSymlinks(filepath.Join(resolved, source))
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(resolved, target)
		if err != nil || !filepath.IsLocal(relative) {
			return errors.New("input escapes files-from folder")
		}
		file, err := bytestore.OpenRegular(root, relative)
		if err != nil {
			return err
		}
		ref, err := bytestore.Identify(ctx, file)
		if err == nil {
			err = c.UploadJobInputFile(ctx, file, ref)
		}
		if err = errors.Join(err, file.Close()); err != nil {
			return err
		}
		files[name] = ref
	}
	spec.Files, spec.Inputs = files, nil
	return nil
}

func (c Client) UploadLocalFile(ctx context.Context, path string) (FileRef, error) {
	ref, err := IdentifyFile(path)
	if err != nil {
		return FileRef{}, err
	}
	return ref, c.UploadFile(ctx, path, ref)
}

// DownloadNewFile resumes a verified download and publishes it under an
// unused name.
func (c Client) DownloadNewFile(ctx context.Context, ref FileRef, dest string) error {
	if _, err := os.Lstat(dest); err == nil {
		return errors.New("destination exists")
	} else if !os.IsNotExist(err) {
		return err
	}
	partial := dest + ".myce-partial"
	if err := c.DownloadFile(ctx, ref, partial); err != nil {
		return err
	}
	if err := os.Link(partial, dest); err != nil {
		return err
	}
	if err := os.Remove(partial); err != nil {
		return err
	}
	return bytestore.SyncDir(filepath.Dir(dest))
}
