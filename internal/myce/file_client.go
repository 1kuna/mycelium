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

// fileStoreCodes classifies the queue's file error codes. Only explicit
// store decisions are refusals; a resumable exchange recovers by checking
// the blob and its accepted offset. busyCodes resume only as a 503.
var fileStoreCodes, busyCodes = func() (map[string]fileTransferState, map[string]bool) {
	codes := map[string]fileTransferState{}
	for state, names := range map[fileTransferState]string{
		fileStoreResume:     "file_upload_interrupted file_upload_locked file_upload_not_found file_upload_offset_mismatch",
		fileTransferPending: "checkpoint_mirror_pending request_stale",
		fileTransferRefused: "file_store_capacity file_store_unavailable file_input_claim_required input_blob_missing " +
			"input_blob_corrupt input_blob_unavailable file_upload_unavailable file_upload_conflict file_upload_integrity " +
			"file_upload_invalid file_upload_method_unsupported file_upload_version_unsupported file_upload_size_exceeded " +
			"checkpoint_mirror_unavailable result_expired authentication_required job_spec_invalid request_invalid request_budget_invalid",
	} {
		for _, name := range strings.Fields(names) {
			codes[name] = state
		}
	}
	busy := map[string]bool{}
	for _, name := range strings.Fields("status_unavailable request_capacity_unavailable queue_stopping shared_file_store_unready shared_queue_control_retry file_blob_unavailable") {
		busy[name] = true
	}
	return codes, busy
}()

func classifyFileStoreResponse(status int, code string) fileTransferState {
	if !busyCodes[code] {
		return fileStoreCodes[code]
	}
	if status == http.StatusServiceUnavailable {
		return fileStoreResume
	}
	return 0
}

// fileTransferError reads a refusal from a file route. HEAD has no body, and
// older queues may send the code only in the JSON body.
func fileTransferError(res *http.Response, fallback string, now time.Time) error {
	var body struct{ Code, Error string }
	if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&body) != nil {
		body = struct{ Code, Error string }{}
	}
	failure := &HTTPError{Status: res.StatusCode, Code: cmp.Or(body.Code, res.Header.Get("X-Myce-Error-Code")),
		Message: fallback, RetryAfter: retryAfter(res.Header.Get("Retry-After"), now)}
	if classifyFileStoreResponse(failure.Status, failure.Code) == fileTransferRefused {
		failure.Message = cmp.Or(body.Error, rejectionMessages[failure.Code], fallback)
	}
	if failure.Code != "request_failed" && !publicErrorCode(failure.Code) {
		failure.Code = ""
	}
	return failure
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

// idleConn fails a read or write after idle without progress.
type idleConn struct {
	net.Conn
	idle time.Duration
}

func (c idleConn) Read(p []byte) (int, error) { return c.timed(c.SetReadDeadline, c.Conn.Read, p) }

func (c idleConn) Write(p []byte) (int, error) { return c.timed(c.SetWriteDeadline, c.Conn.Write, p) }

func (c idleConn) timed(deadline func(time.Time) error, io func([]byte) (int, error), p []byte) (int, error) {
	deadline(time.Now().Add(c.idle))
	n, err := io(p)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		err = fmt.Errorf("%w: no network progress for %s", errFileTransferStalled, c.idle)
	}
	return n, err
}

// fileHTTP is the caller's client, without a whole-request timeout or
// redirects, and with an idle check on each connection it dials.
func (c Client) fileHTTP() *http.Client {
	var hc http.Client
	if c.HTTP != nil {
		hc = *c.HTTP
	}
	hc.Timeout = 0
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var base *http.Transport
	switch t := hc.Transport.(type) {
	case nil:
		base = clientTransport
	case *http.Transport:
		base = t
	default:
		return &hc // A test or custom transport owns its connections.
	}
	idle := c.fileIdle()
	dialer := base.DialContext
	if dialer == nil {
		dialer = (&net.Dialer{Timeout: idle, KeepAlive: 30 * time.Second}).DialContext
	}
	transport := base.Clone()
	transport.ResponseHeaderTimeout = 0
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dialer(ctx, network, address)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errFileTransferDial, err)
		}
		return idleConn{conn, idle}, nil
	}
	hc.Transport = transport
	return &hc
}

// fileRequest sends one file exchange. Reads retry under the shared read
// policy; uploads reconcile their own offsets instead.
func (c Client) fileRequest(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error) {
	defer c.publication.request(c.clock(), method, path)()
	read := idempotentRead(method, path) && body == nil
	if !read || c.singleAttempt {
		return c.fileRequestOnce(ctx, method, path, body, headers)
	}
	var res *http.Response
	err := c.retryWithin(ctx, func(ctx context.Context, one Client) (err error) {
		res, err = one.fileRequestOnce(ctx, method, path, nil, headers)
		if err == nil && retryReadStatus(res.StatusCode) {
			err = fileTransferError(res, "file read failed", c.clock().Now())
			res.Body.Close()
			res = nil
		}
		return err
	}, RetryStatusRead, nil)
	return res, err
}

func (c Client) fileRequestOnce(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error) {
	c = c.queueRequestClient()
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, body)
	if err != nil {
		return nil, err
	}
	fileStoreSubmissionHeaders(ctx, req)
	req.Header.Set("Authorization", "Bearer "+c.Token)
	if method == http.MethodPatch {
		// Ask for 102 progress while a large final upload is placed.
		req.Header.Set("X-Myce-Upload-Finalizing", "1")
		req.Header.Set("X-Myce-Upload-Progress", (c.fileIdle() / 4).String())
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	res, err := c.doQueueRequest(c.fileHTTP(), req, idempotentRead(method, path))
	if err != nil {
		err = fmt.Errorf("file transfer connection failed: %w", err)
	}
	return res, err
}

func (c Client) transfer() bytestore.Transfer {
	return bytestore.Transfer{Request: c.fileRequest, Error: func(res *http.Response, fallback string) error {
		return fileTransferError(res, fallback, c.clock().Now())
	}}
}

// PreflightFileStore asks the queue whether a manifest fits before uploading it.
func (c Client) PreflightFileStore(ctx context.Context, files FileManifest) error {
	return c.Call(ctx, http.MethodPost, filePreflightPath, files, nil)
}

func (c Client) HasFile(ctx context.Context, ref FileRef) (err error) {
	done := stagingMeasure(ctx, stageBlobHead)
	defer func() { done(err) }()
	if present, err := c.transfer().Has(ctx, ref); err != nil {
		return err
	} else if !present {
		return &HTTPError{Status: http.StatusNotFound, Message: "file unavailable"}
	}
	c.publication.confirm(ref)
	return nil
}

// uploadPath uploads the file at path, opened once and checked to still
// hold ref before any byte is sent.
func (c Client) uploadPath(ctx context.Context, path string, ref FileRef, purpose string) error {
	measured := stagingMeasure(ctx, stageVerify)
	f, err := bytestore.OpenPath(path)
	if err != nil {
		measured(err)
		return err
	}
	defer f.Close()
	held, err := bytestore.Identify(ctx, f)
	if err == nil && held != ref {
		err = bytestore.ErrIntegrity
	}
	if measured(err); err != nil {
		return err
	}
	return c.upload(ctx, f, ref, purpose)
}

type acceptedOffsetKey struct{}

// upload sends a file, resuming from the queue's durable offset after each
// transient failure until the owner's context ends. An input for a
// submission first takes the claim earlier queues ask for.
func (c Client) upload(ctx context.Context, src io.ReadSeeker, ref FileRef, purpose string) error {
	if id := fileIdentityOf(ctx); id.submission != nil && id.attempt == nil {
		var claim struct{ ID string }
		request := map[string]any{"project": id.submission.Project, "class": id.submission.Class, "file": ref}
		if err := c.Call(ctx, http.MethodPost, "/api/files/input-claims", request, &claim); err != nil {
			return err
		}
		ctx = context.WithValue(ctx, fileInputClaimKey{}, claim.ID)
	}
	reportAccepted, _ := ctx.Value(acceptedOffsetKey{}).(func(int64))
	sender := c.transfer()
	sender.Accepted = func(offset int64) {
		c.publication.acceptOffset(ref, offset, c.clock().Now())
		if reportAccepted != nil {
			reportAccepted(offset)
		}
	}
	var backoff retryBackoff
	for {
		if err := c.ownerError(ctx); err != nil {
			return err
		}
		began := c.clock().Now()
		err := sender.Send(ctx, src, ref, purpose)
		if err == nil {
			c.publication.confirm(ref)
			return nil
		}
		if c.singleAttempt || !retryTransient(err) {
			return err
		}
		c.publication.failed(err)
		wait := backoff.next(err, c.clock().Now().Sub(began), c.Jitter)
		if stopped := c.pause(ctx, wait); stopped != nil {
			return &clientRetryStopped{err, stopped}
		}
	}
}

// retryFileRead retries a read unless the local disk failed.
func retryFileRead(err error) bool {
	var pathErr *fs.PathError
	if errors.Is(err, errFileTransferLocal) || errors.As(err, &pathErr) {
		return false
	}
	return RetryStatusRead(err)
}

// retryFileUpload also retries what an upload resumes by probing the blob
// and its offset with HEAD.
func retryFileUpload(err error) bool { return retryFileRead(err) || retryTransient(err) }

// DownloadFile downloads a blob, resuming a partial dest.
func (c Client) DownloadFile(ctx context.Context, ref FileRef, dest string) error {
	return c.downloadFrom(ctx, ref, dest, "")
}

// downloadFrom downloads ref from a route other than the blob route when
// from is set.
func (c Client) downloadFrom(ctx context.Context, ref FileRef, dest, from string) (err error) {
	traceSharedFile(ctx, ref)
	done := stagingMeasure(ctx, stageDownload)
	defer func() {
		done(err)
		err = tracedSharedError(ctx, err)
	}()
	if c.singleAttempt {
		return c.transfer().Download(ctx, ref, dest, from)
	}
	return c.retryWithin(ctx, func(ctx context.Context, one Client) error {
		return one.transfer().Download(ctx, ref, dest, from)
	}, retryFileRead, nil)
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

// InputImportTransfer is one upload's local reads and the latest offset the
// queue confirmed durable; nil until one is confirmed.
type InputImportTransfer struct {
	SizeBytes       int64  `json:"size_bytes"`
	ReadThrough     int64  `json:"read_through_bytes"`
	ConfirmedOffset *int64 `json:"confirmed_offset_bytes,omitempty"`
}

func (t *InputImportTransfer) accepted(offset int64) {
	t.ReadThrough = max(t.ReadThrough, offset)
	t.ConfirmedOffset = &offset
}

// ImportStagedInputs preflights a submission, then uploads its inputs,
// retrying only the ones not yet uploaded.
func (c Client) ImportStagedInputs(ctx context.Context, spec Spec, inputs map[string]StagedInput, names string, retry func(InputImportProgress, error, time.Duration)) (InputImportProgress, error) {
	ctx = WithFileStoreSubmission(ctx, spec)
	progress := InputImportProgress{Phase: "preflight", Input: names, Started: time.Now()}
	for _, input := range inputs {
		progress.Shared = progress.Shared || input.Shared
	}
	preflighted, uploaded, current := false, map[string]bool{}, ""
	step := func(ctx context.Context, one Client) error {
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
			if current != name || progress.Transfer == nil {
				current = name
				progress = InputImportProgress{Phase: "upload", Input: input.Name, Started: time.Now(), Shared: input.Shared,
					Transfer: &InputImportTransfer{SizeBytes: input.Ref.SizeBytes}}
			}
			watched := context.WithValue(ctx, acceptedOffsetKey{}, progress.Transfer.accepted)
			if err := one.uploadPath(watched, input.Path, input.Ref, jobInputUploadPurpose); err != nil {
				return err
			}
			uploaded[name] = true
		}
		return nil
	}
	retryable := func(err error) bool {
		if preflighted {
			return retryFileUpload(err)
		}
		return RetryStatusRead(err)
	}
	err := c.retryOperation(ctx, step, retryable, func(cause error, delay time.Duration) {
		if retry != nil {
			retry(progress, cause, delay)
		}
	})
	return progress, err
}

// StageLocalInputs uploads the inputs mapped from folder and replaces the
// mapping with their content IDs.
func (c Client) StageLocalInputs(ctx context.Context, spec *Spec, folder string) error {
	if len(spec.Files) > 0 {
		return errors.New("files-from cannot be combined with files")
	}
	base, err := filepath.EvalSymlinks(folder)
	if err == nil {
		base, err = filepath.Abs(base)
	}
	if err != nil {
		return err
	}
	dir, err := os.OpenRoot(base)
	if err != nil {
		return err
	}
	defer dir.Close()
	ctx = WithFileStoreSubmission(ctx, *spec)
	staged := FileManifest{}
	for name, source := range spec.Inputs {
		if filepath.IsAbs(source) {
			return errors.New("input source must be relative")
		}
		ref, err := c.uploadFrom(ctx, dir, base, source)
		if err != nil {
			return err
		}
		staged[name] = ref
	}
	spec.Files, spec.Inputs = staged, nil
	return nil
}

// uploadFrom uploads one input below base through a single open handle,
// refusing a path that resolves outside base.
func (c Client) uploadFrom(ctx context.Context, dir *os.Root, base, source string) (FileRef, error) {
	resolved, err := filepath.EvalSymlinks(filepath.Join(base, source))
	if err != nil {
		return FileRef{}, err
	}
	rel, err := filepath.Rel(base, resolved)
	if err != nil || !filepath.IsLocal(rel) {
		return FileRef{}, errors.New("input escapes files-from folder")
	}
	f, err := bytestore.OpenRegular(dir, rel)
	if err != nil {
		return FileRef{}, err
	}
	defer f.Close()
	ref, err := bytestore.Identify(ctx, f)
	if err != nil {
		return FileRef{}, err
	}
	return ref, c.upload(ctx, f, ref, jobInputUploadPurpose)
}

// UploadLocalFile identifies a file and uploads it with no purpose.
func (c Client) UploadLocalFile(ctx context.Context, path string) (ref FileRef, err error) {
	if ref, err = IdentifyFile(path); err == nil {
		err = c.uploadPath(ctx, path, ref, "")
	}
	return ref, err
}

// DownloadNewFile downloads beside dest and links the verified file into
// place, so dest never exists partly written and is never replaced.
func (c Client) DownloadNewFile(ctx context.Context, ref FileRef, dest string) error {
	switch _, err := os.Lstat(dest); {
	case err == nil:
		return errors.New("destination exists")
	case !os.IsNotExist(err):
		return err
	}
	partial := dest + ".myce-partial"
	err := c.DownloadFile(ctx, ref, partial)
	if err == nil {
		err = os.Link(partial, dest)
	}
	if err == nil {
		err = os.Remove(partial)
	}
	if err == nil {
		err = bytestore.SyncDir(filepath.Dir(dest))
	}
	return err
}
