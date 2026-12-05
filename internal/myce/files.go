package myce

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"

	"github.com/tus/tusd/v2/pkg/filelocker"
	tus "github.com/tus/tusd/v2/pkg/handler"
)

// FileRef identifies immutable bytes. Names live in a separate manifest.
type FileRef = jobfiles.FileRef
type FileManifest = jobfiles.FileManifest

func IdentifyFile(path string) (FileRef, error) {
	return identifyFileContext(context.Background(), path)
}

func identifyFileContext(ctx context.Context, path string) (FileRef, error) {
	return jobfiles.IdentifyPath(ctx, path)
}

// IdentifyOpenFile hashes a regular file through its already-open handle.
func IdentifyOpenFile(ctx context.Context, f *os.File) (FileRef, error) {
	return filestore.Identify(ctx, f)
}

func verifyFile(ctx context.Context, path string, ref FileRef) (verifyErr error) {
	done := stagingMeasure(ctx, stageVerify)
	defer func() { done(verifyErr) }()
	return jobfiles.VerifyPath(ctx, path, ref)
}

// FileStore is the queue's content-addressed store with its configured size
// and the share kept for production writes.
type FileStore struct {
	*filestore.Store
	root              string
	limit             int64
	productionReserve uint64
	locks             tus.Locker
	diskProbe         func(string) (DiskReading, error)
	// The bytes in blobs/. A walk counts them when the store opens and each
	// sweep's walk corrects the count; placements add to it in between.
	// counted closes after the first walk that succeeds; recounting keeps
	// walks from overlapping.
	stored      atomic.Uint64
	counted     chan struct{}
	countedOnce sync.Once
	recounting  sync.Mutex
	// When the next sweep may walk the store; sweepFileStore owns both.
	sweepAt   time.Time
	sweepCost time.Duration
	// The latest write the disk floor refused, for a worker sharing the volume.
	blocked atomic.Pointer[blockedFileStoreWrite]
}

type blockedFileStoreWrite struct {
	at   time.Time
	need uint64
}

type FileConfig struct {
	Checkpoints bool `json:"checkpoints"`
}

type fileStoreConfiguration struct {
	root        string
	limit       int64
	checkpoints bool
}

// Stored inputs and their results use the queue file store independently of
// checkpoint mode. FileTransport continues to select file-store checkpoints.
func (j Job) storedFileResults() bool {
	if j.Spec.ephemeral() || j.FileTransport || len(jobInputFiles(&j))+len(j.Spec.ModelSnapshots) > 0 {
		return true
	}
	for _, input := range j.Spec.SharedInputs {
		if !j.Spec.extensionJob() || input.NAS == "" {
			return true
		}
	}
	return false
}

func (q *Queue) prepareFileStore(root string, limit int64, reserve uint64) (*FileStore, error) {
	if limit <= 0 || reserve > uint64(limit) {
		return nil, errors.New("file store needs a positive size and a production share no larger than it")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err = PrepareStateRoots(root); err != nil {
		return nil, err
	}
	if root, err = filepath.EvalSymlinks(root); err != nil {
		return nil, err
	}
	if err = noModelSymlinks(root, false); err != nil {
		return nil, err
	}
	store, err := filestore.Open(root, q.clock.Now)
	if err != nil {
		return nil, err
	}
	s := &FileStore{Store: store, root: root, limit: limit, productionReserve: reserve, locks: q.uploadLocks, diskProbe: workerDiskProbe, counted: make(chan struct{})}
	if s.locks == nil {
		s.locks = filelocker.New(filepath.Join(root, "uploads"))
	}
	// The walk can take a minute on a network share (#2144), so it runs
	// beside startup; admission waits for it, and a failed walk leaves the
	// count to the first sweep.
	go func() {
		if err := s.recount(s.Stored); err != nil {
			log.Printf("file store count deferred to the sweep error=%q", err)
		}
	}()
	return s, nil
}

// recount replaces the stored count with walk's total plus what was placed
// while it walked. A placement the walk also saw stays counted twice until
// the next walk, which errs toward refusing.
func (s *FileStore) recount(walk func() (uint64, error)) error {
	s.recounting.Lock()
	defer s.recounting.Unlock()
	before := s.stored.Load()
	walked, err := walk()
	if err != nil {
		return err
	}
	s.stored.Add(walked - before) // Wraps for a shrinking count; the sum is still right.
	s.countedOnce.Do(func() { close(s.counted) })
	return nil
}

// withUploadLocks gives a shared member's turn the member's upload locks.
func withUploadLocks(locks tus.Locker) QueueOption {
	return func(q *Queue) { q.uploadLocks = locks }
}

func (q *Queue) ConfigureFileStore(root string, limit int64, checkpoints bool) error {
	if q.fileStoreProductionReserve < 0 {
		return errors.New("file store needs a positive size and a production share no larger than it")
	}
	s, err := q.prepareFileStore(root, limit, uint64(q.fileStoreProductionReserve))
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.files != nil && q.files.root != s.root && len(q.bundleReferences()) > 0 {
		return errors.New("bundle storage already bound; select the file store with WithFileStore when opening the queue")
	}
	q.files = s
	q.fileCheckpoints = checkpoints
	q.republishReads()
	return nil
}

func WithFileStoreProductionReserve(bytes int64) QueueOption {
	return func(q *Queue) { q.fileStoreProductionReserve = bytes }
}

func (s *FileStore) blob(ref FileRef) string { return s.BlobPath(ref.SHA256) }

// verify confirms the exact bytes are stored. Their name is their digest,
// checked when they arrived.
func (s *FileStore) verify(_ context.Context, ref FileRef) (verifyErr error) {
	return s.Has(ref)
}

// syncDir is the durability barrier for a directory; tests may inject it.
func (s *FileStore) syncDir(dir string) error {
	if s.SyncDir != nil {
		return s.SyncDir(dir)
	}
	return filestore.SyncDir(dir)
}

// FileStoreStatus is the store's size against its limit and the disk floor.
// Store is a public role name, never a private filesystem path.
type FileStoreStatus struct {
	Store                  string `json:"store"`
	UsedBytes              uint64 `json:"used_bytes"`
	OpenUploadBytes        uint64 `json:"open_upload_bytes"`
	FreeBytes              uint64 `json:"free_bytes"`
	LimitBytes             uint64 `json:"limit_bytes"`
	ProductionReserveBytes uint64 `json:"production_reserve_bytes"`
	DiskFreeBytes          uint64 `json:"disk_free_bytes"`
	FloorBytes             uint64 `json:"floor_bytes"`
	Error                  string `json:"error,omitempty"`
	volumeFree             uint64 // What the disk floor alone leaves.
}

// capacity reads the volume now; stored bytes come from the running count.
func (s *FileStore) capacity() FileStoreStatus {
	status := FileStoreStatus{Store: "queue-file-store", LimitBytes: uint64(s.limit), ProductionReserveBytes: s.productionReserve, UsedBytes: s.stored.Load()}
	select {
	case <-s.counted:
	default:
		status.Error = "file store capacity unavailable: stored bytes not yet counted"
		return status
	}
	pending, err := s.Pending()
	disk, diskErr := s.diskProbe(s.root)
	if err = errors.Join(err, diskErr); err != nil || disk.TotalBytes == 0 {
		status.Error = "file store capacity unavailable"
		return status
	}
	status.OpenUploadBytes = pending
	status.DiskFreeBytes, status.FloorBytes = disk.FreeBytes, jobfiles.DiskFloor(disk.TotalBytes)
	committed := addDiskBytes(status.UsedBytes, pending)
	status.volumeFree = disk.FreeBytes - min(disk.FreeBytes, addDiskBytes(status.FloorBytes, pending))
	status.FreeBytes = min(status.LimitBytes-min(status.LimitBytes, committed), status.volumeFree)
	return status
}

// fileStoreObservation feeds the status page; reading it walks no store.
type fileStoreObservation struct{ store *FileStore }

func (q *Queue) captureFileStoreStatus() fileStoreObservation { return fileStoreObservation{q.files} }

func (v fileStoreObservation) status(context.Context) *FileStoreStatus {
	if v.store == nil {
		return nil
	}
	status := v.store.capacity()
	return &status
}

// admitFileWrite refuses need new bytes the store can't hold for this request.
func (q *Queue) admitFileWrite(r *http.Request, need uint64) error {
	if need == 0 {
		return nil
	}
	q.mu.RLock()
	store := q.files
	production := q.productionFileWrite(r)
	q.mu.RUnlock()
	if store == nil {
		return sharedFileStoreUnready()
	}
	return store.admit(r.Context(), need, production)
}

// admit refuses need new bytes past the store's limit or below the disk floor
// (MY-58). Production writes may use the production share; others may not.
// It first waits for the count of stored bytes, one walk after startup.
func (s *FileStore) admit(ctx context.Context, need uint64, production bool) error {
	if need == 0 {
		return nil
	}
	select {
	case <-s.counted:
	case <-ctx.Done():
		return ctx.Err()
	}
	status := s.capacity()
	if status.Error != "" {
		return &HTTPError{Status: http.StatusServiceUnavailable, Code: "file_store_unavailable", Message: "queue-file-store capacity unavailable; retry when storage is healthy"}
	}
	free := status.FreeBytes
	if !production {
		free -= min(free, status.ProductionReserveBytes)
	}
	if need > free {
		if need > status.volumeFree {
			s.blocked.Store(&blockedFileStoreWrite{s.Now(), need})
		}
		return &HTTPError{Status: http.StatusInsufficientStorage, Code: "file_store_capacity", Message: fmt.Sprintf(
			"queue-file-store: need=%d bytes free=%d bytes used=%d bytes disk_free=%d bytes floor=%d bytes production_reserve=%d bytes; files nothing references go when retention ends, or raise --file-store-bytes or free space on the queue volume",
			need, free, status.UsedBytes, status.DiskFreeBytes, status.FloorBytes, status.ProductionReserveBytes)}
	}
	return nil
}

// Caller holds q.mu. A write that names no job may use the production share,
// as writes from clients that send no identity always could.
func (q *Queue) productionFileWrite(r *http.Request) bool {
	if a, ok := r.Context().Value(fileStoreAttemptKey{}).(fileStoreAttempt); ok {
		j := q.s.Jobs[a.ID]
		return j != nil && q.priorityMatch(j.Spec).Tier == "production"
	}
	if s, ok := r.Context().Value(fileStoreSubmissionKey{}).(Spec); ok {
		if s.Class == "" {
			s.Class = q.s.Policies[s.Project].DefaultCallPriority
		}
		return s.Class != "" && s.Class != "experiment" && q.priorityMatch(s).Tier == "production"
	}
	return true
}

// PreflightFileStore checks that a whole manifest fits before its first
// upload. Stored blobs and the declared part of open uploads need no room.
func (q *Queue) PreflightFileStore(r *http.Request, files FileManifest) error {
	if err := files.Validate(); err != nil {
		return err
	}
	q.mu.RLock()
	store := q.files
	q.mu.RUnlock()
	if store == nil {
		return sharedFileStoreUnready()
	}
	var need uint64
	seen := map[string]bool{}
	for _, ref := range files {
		if !seen[ref.SHA256] && store.Has(ref) != nil {
			need = addDiskBytes(need, uint64(ref.SizeBytes))
		}
		seen[ref.SHA256] = true
	}
	return q.admitFileWrite(r, need)
}

type fileStoreResponseKind uint8

const (
	fileStoreResume fileStoreResponseKind = iota + 1
	fileStorePending
	fileStoreRefused
)

// A resumable exchange can recover by checking the blob and accepted offset.
// A store decision ends the exchange and may require intervention.
func classifyFileStoreResponse(status int, code string) fileStoreResponseKind {
	switch code {
	case "status_unavailable", "request_capacity_unavailable", "queue_stopping", "shared_file_store_unready", "shared_queue_control_retry":
		if status == http.StatusServiceUnavailable {
			return fileStoreResume
		}
	case "file_upload_interrupted", "file_upload_locked", "file_upload_not_found", "file_upload_offset_mismatch":
		return fileStoreResume
	case "checkpoint_mirror_pending", "request_stale":
		return fileStorePending
	case "file_store_capacity", "file_store_unavailable", "file_input_claim_required",
		"input_blob_missing", "input_blob_corrupt", "input_blob_unavailable", "file_blob_unavailable",
		"file_upload_unavailable", "file_upload_conflict", "file_upload_integrity", "file_upload_invalid",
		"file_upload_method_unsupported", "file_upload_version_unsupported", "file_upload_size_exceeded",
		"checkpoint_mirror_unavailable", "result_expired", "authentication_required", "job_spec_invalid", "request_invalid", "request_budget_invalid":
		return fileStoreRefused
	}
	return 0
}

const attemptOutputUploadPurpose = "attempt-output"
const jobInputUploadPurpose = "job-input"
const fileImportUploadPurpose = "import"

func (a API) registerFiles(mux *requestMux) {
	q := a.Queue
	mux.HandleFunc("GET /api/files/config", func(w http.ResponseWriter, r *http.Request) { respond(w, FileConfig{q.fileCheckpoints}, nil) })
	if q.files == nil && q.sharedWriter == nil {
		return
	}
	// The previous release's clients ask for a claim before each input upload.
	// Bytes are kept by reference and retention now, so any claim is good.
	mux.HandleFunc("POST /api/files/input-claims", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Project string  `json:"project"`
			Class   string  `json:"class,omitempty"`
			File    FileRef `json:"file"`
		}
		if !decode(w, r, &request) {
			return
		}
		if request.Project == "" || request.File.Validate() != nil {
			respond(w, nil, reject("job_spec_invalid", errors.New("input claim requires project and file")))
			return
		}
		respond(w, map[string]any{"id": "claim-" + request.File.SHA256, "project": request.Project, "class": request.Class, "file": request.File}, nil)
	})
	mux.HandleFunc("POST /api/files/preflight", func(w http.ResponseWriter, r *http.Request) {
		r, err := fileStoreSubmissionRequest(r)
		if err != nil {
			respond(w, nil, reject("job_spec_invalid", err))
			return
		}
		var files FileManifest
		if !decode(w, r, &files) {
			return
		}
		respondOperation(w, map[string]bool{"ok": true}, q.PreflightFileStore(r, files), "job_spec_invalid")
	})
	mux.HandleFunc(filestore.UploadPath, a.serveUploads)
	mux.HandleFunc("GET "+filestore.BlobPath+"{hash}", func(w http.ResponseWriter, r *http.Request) { a.serveBlob(w, r, false) })
	mux.HandleFunc("GET "+filestore.BlobPath+"{hash}/metadata", func(w http.ResponseWriter, r *http.Request) { a.serveBlob(w, r, true) })
	mux.HandleFunc("POST /api/files/checkpoint", a.checkpointHandler)
	mux.HandleFunc("POST /api/files/checkpoint/status", a.checkpointGenerationStatus)
	mux.HandleFunc("POST "+checkpointDirectEndpoint, a.checkpointDirect)
	mux.HandleFunc("GET /api/files/checkpoint/resume/{hash}", a.checkpointGenerationDownload)
}

func (a API) serveUploads(w http.ResponseWriter, r *http.Request) {
	q := a.Queue
	q.mu.RLock()
	store := q.files
	q.mu.RUnlock()
	if store == nil {
		respond(w, nil, sharedFileStoreUnready())
		return
	}
	r, err := fileStoreSubmissionRequest(r)
	if err != nil {
		respond(w, nil, reject("job_spec_invalid", err))
		return
	}
	filestore.Uploads{
		Store: store.Store, Locks: store.locks,
		Authorize: func(r *http.Request, _ filestore.Ref) error { return q.checkFileStoreAttempt(r.Context()) },
		Admit:     func(r *http.Request, ref filestore.Ref) error { return q.admitFileWrite(r, uint64(ref.SizeBytes)) },
		Placed: func(r *http.Request, ref filestore.Ref, fresh bool) (http.Header, error) {
			if fresh {
				store.stored.Add(uint64(ref.SizeBytes))
			}
			// A fresh input placed for a submission is verified for its client.
			if declaredUploadPurpose(r) == jobInputUploadPurpose && r.Context().Value(fileStoreAttemptKey{}) == nil {
				return http.Header{filestore.VerifiedUploadHeader: {ref.SHA256}}, nil
			}
			return nil, nil
		},
		Error: respondError,
	}.ServeHTTP(w, r)
}

func declaredUploadPurpose(r *http.Request) string {
	for _, pair := range strings.Split(r.Header.Get("Upload-Metadata"), ",") {
		if key, value, _ := strings.Cut(strings.TrimSpace(pair), " "); key == "purpose" {
			purpose, _ := base64.StdEncoding.DecodeString(value)
			return string(purpose)
		}
	}
	return ""
}

// PreflightFileStore asks the queue whether a manifest fits before uploading it.
func (c Client) PreflightFileStore(ctx context.Context, files FileManifest) error {
	return c.Call(ctx, http.MethodPost, "/api/files/preflight", files, nil)
}

func (a API) serveBlob(w http.ResponseWriter, r *http.Request, metadata bool) {
	q := a.Queue
	q.mu.RLock()
	store := q.files
	q.mu.RUnlock()
	if store == nil {
		respond(w, nil, sharedFileStoreUnready())
		return
	}
	r, err := fileStoreSubmissionRequest(r)
	if err != nil {
		respond(w, nil, reject("job_spec_invalid", err))
		return
	}
	filestore.Blobs{
		Store: store.Store,
		Gone:  func(_ *http.Request, hash string) bool { return q.expiredBlob(hash) },
		Head:  func(r *http.Request, _ filestore.Ref) error { return q.checkFileStoreAttempt(r.Context()) },
		Error: respondError,
	}.Serve(w, r, r.PathValue("hash"), metadata)
}

// Queue waits must not keep abandoned HTTP requests alive. The waiter only
// acquires and releases the lock; it never executes work.
func lockUploadContext(ctx context.Context, lock, unlock func()) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ctx.Done() == nil {
		lock()
		return nil
	}
	acquired := make(chan struct{})
	go func() {
		lock()
		select {
		case acquired <- struct{}{}:
		case <-ctx.Done():
			unlock()
		}
	}()
	select {
	case <-acquired:
		if err := ctx.Err(); err != nil {
			unlock()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// File transfers have no whole-request deadline: files have no size bound.
// A connection fails instead when no byte moves for the idle window, by
// default RFC 6298's 60-second maximum retransmission timeout: TCP itself has
// given up on a peer silent that long. A queue placing a large final upload
// sends 102 responses, which count as bytes moving.
var errFileTransferStalled = errors.New("file transfer stalled")
var errFileTransferDial = errors.New("file transfer dial failed")
var errFileTransferLocal = filestore.ErrLocal

const fileTransferIdle = 60 * time.Second

func (c Client) fileIdle() time.Duration {
	if c.transferIdle > 0 {
		return c.transferIdle
	}
	return fileTransferIdle
}

type idleConn struct {
	net.Conn
	idle time.Duration
}

func (c idleConn) Read(p []byte) (int, error) {
	_ = c.SetReadDeadline(time.Now().Add(c.idle))
	n, err := c.Conn.Read(p)
	return n, stalled(err, c.idle)
}

func (c idleConn) Write(p []byte) (int, error) {
	_ = c.SetWriteDeadline(time.Now().Add(c.idle))
	n, err := c.Conn.Write(p)
	return n, stalled(err, c.idle)
}

func stalled(err error, idle time.Duration) error {
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return fmt.Errorf("%w: no network progress for %s", errFileTransferStalled, idle)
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
		return &hc // A test or custom transport owns its own connections.
	}
	transport := base.Clone()
	idle := c.fileIdle()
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

// fileRequest carries one file exchange with the caller's credential and
// the attempt or submission it belongs to. Reads use the shared retry policy;
// upload writes reconcile their own offsets.
func (c Client) fileRequest(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error) {
	done := c.publication.request(c.clock(), method, path)
	defer done()
	if c.singleAttempt || !idempotentRead(method, path) || body != nil {
		return c.fileRequestOnce(ctx, method, path, body, headers)
	}
	var response *http.Response
	err := c.retryWithin(ctx, func(ctx context.Context, one Client) error {
		var err error
		response, err = one.fileRequestOnce(ctx, method, path, nil, headers)
		if err != nil || !retryReadStatus(response.StatusCode) {
			return err
		}
		if classifyFileStoreResponse(response.StatusCode, response.Header.Get("X-Myce-Error-Code")) == fileStoreRefused {
			return nil
		}
		failure := fileTransferError(response, "file read failed", c.clock().Now())
		response.Body.Close()
		response = nil
		return failure
	}, retryFileRead, nil)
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

func (c Client) transfer() filestore.Transfer {
	return filestore.Transfer{
		Request: c.fileRequest,
		Error:   func(r *http.Response, message string) error { return fileTransferError(r, message, c.clock().Now()) },
	}
}

func (c Client) HasFile(ctx context.Context, ref FileRef) (headErr error) {
	done := stagingMeasure(ctx, stageBlobHead)
	defer func() { done(headErr) }()
	present, err := c.transfer().Has(ctx, ref, nil)
	if err == nil && !present {
		err = &HTTPError{Status: http.StatusNotFound, Message: "file unavailable"}
	}
	if err == nil {
		c.publication.confirm(ref)
	}
	return err
}

const fileUploadChunkSize = filestore.ChunkBytes

func (c Client) UploadFile(ctx context.Context, path string, ref FileRef) error {
	return c.uploadFile(ctx, path, ref, "")
}

// UploadJobInput uploads a submission's input file.
func (c Client) UploadJobInput(ctx context.Context, path string, ref FileRef) error {
	return c.uploadFile(ctx, path, ref, jobInputUploadPurpose)
}

// UploadJobInputFile uploads from an open handle without reopening a pathname.
// The caller owns the handle. Its bytes must still match the identified ref.
func (c Client) UploadJobInputFile(ctx context.Context, f *os.File, ref FileRef) error {
	actual, err := IdentifyOpenFile(ctx, f)
	if err != nil {
		return err
	}
	if actual != ref {
		return errors.New("file changed before upload")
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
		// The previous release's queue may require a claim for each input.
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
		if errors.Is(err, filestore.ErrUploadMissing) {
			err = &uploadPendingError{err}
		}
		if err == nil {
			c.publication.confirm(ref)
		}
		if err == nil || c.singleAttempt || !retryTransient(err) {
			return err
		}
		c.publication.failed(err)
		now := c.clock().Now()
		if stopped := c.pause(ctx, backoff.next(err, now.Sub(started), c.Jitter)); stopped != nil {
			return &clientRetryStopped{err, stopped}
		}
	}
}

// Scoped to upload reconciliation: missing sessions elsewhere remain permanent.
type uploadPendingError struct{ error }

func (e *uploadPendingError) Unwrap() error { return e.error }

// A resumable upload also probes the blob and its accepted offset with HEAD.
func retryFileUpload(err error) bool {
	return retryTransient(err) || retryFileRead(err)
}

func (c Client) DownloadFile(ctx context.Context, ref FileRef, dest string) error {
	return c.downloadFile(ctx, ref, dest, filestore.BlobPath+ref.SHA256)
}

func (c Client) downloadFile(ctx context.Context, ref FileRef, dest, endpoint string) (stageErr error) {
	traceSharedFile(ctx, ref)
	defer func() { stageErr = tracedSharedError(ctx, stageErr) }()
	done := stagingMeasure(ctx, stageDownload)
	defer func() { done(stageErr) }()
	if c.singleAttempt {
		return c.transfer().Download(ctx, ref, dest, endpoint)
	}
	return c.retryWithin(ctx, func(ctx context.Context, one Client) error {
		return one.transfer().Download(ctx, ref, dest, endpoint)
	}, retryFileRead, nil)
}

func retryFileRead(err error) bool {
	var api *HTTPError
	if errors.As(err, &api) {
		if kind := classifyFileStoreResponse(api.Status, api.Code); kind != 0 {
			return kind == fileStoreResume
		}
	}
	var local *fs.PathError
	return !errors.Is(err, errFileTransferLocal) && !errors.As(err, &local) && RetryStatusRead(err)
}

func fileTransferError(res *http.Response, message string, now time.Time) error {
	delay := retryAfter(res.Header.Get("Retry-After"), now)
	if res.Header.Get("X-Myce-Error-Code") == "file_blob_unavailable" {
		return &HTTPError{Status: res.StatusCode, Code: "file_blob_unavailable", Message: "queue blob read failed", RetryAfter: delay}
	}
	var body struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&body) == nil {
		if classifyFileStoreResponse(res.StatusCode, body.Code) == fileStoreRefused {
			return &HTTPError{Status: res.StatusCode, Code: body.Code, Message: body.Error, RetryAfter: delay}
		}
		if publicErrorCode(body.Code) || body.Code == "request_failed" {
			return &HTTPError{Status: res.StatusCode, Code: body.Code, Message: message, RetryAfter: delay}
		}
	}
	if res.StatusCode == http.StatusGone && res.Header.Get("X-Myce-Error-Code") == "result_expired" {
		return resultExpired()
	}
	// HEAD has no response body; upload errors keep their typed code here.
	if code := res.Header.Get("X-Myce-Error-Code"); publicErrorCode(code) || code == "request_failed" {
		return &HTTPError{Status: res.StatusCode, Code: code, Message: message, RetryAfter: delay}
	}
	return &HTTPError{Status: res.StatusCode, Message: message, RetryAfter: delay}
}

// The attempt or submission a file request belongs to travels in headers.
type fileStoreSubmissionKey struct{}
type fileStoreAttemptKey struct{}
type fileInputClaimKey struct{}
type fileStoreAttempt struct {
	Execution
	Machine string `json:"machine"`
	Session string `json:"session"`
}

// WithFileStoreSubmission names the submission an input upload belongs to.
func WithFileStoreSubmission(ctx context.Context, s Spec) context.Context {
	return context.WithValue(ctx, fileStoreSubmissionKey{}, Spec{Project: s.Project, Class: jobClass(s)})
}

func withFileStoreAttempt(ctx context.Context, j Job) context.Context {
	return context.WithValue(ctx, fileStoreAttemptKey{}, fileStoreAttempt{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session})
}

func fileStoreSubmissionHeaders(ctx context.Context, r *http.Request) {
	if id, ok := ctx.Value(fileInputClaimKey{}).(string); ok {
		r.Header.Set("X-Myce-Input-Claim", id)
	}
	if s, ok := ctx.Value(fileStoreSubmissionKey{}).(Spec); ok {
		r.Header.Set("X-Myce-Project", s.Project)
		r.Header.Set("X-Myce-Class", s.Class)
	}
	if attempt, ok := ctx.Value(fileStoreAttemptKey{}).(fileStoreAttempt); ok {
		b, _ := json.Marshal(attempt)
		r.Header.Set("X-Myce-File-Attempt", string(b))
	}
}

func fileStoreSubmissionRequest(r *http.Request) (*http.Request, error) {
	ctx := r.Context()
	if raw := r.Header.Get("X-Myce-File-Attempt"); raw != "" {
		var attempt fileStoreAttempt
		if err := json.Unmarshal([]byte(raw), &attempt); err != nil {
			return nil, err
		}
		ctx = context.WithValue(ctx, fileStoreAttemptKey{}, attempt)
	}
	if r.Header.Get("X-Myce-Project") != "" || r.Header.Get("X-Myce-Class") != "" {
		s := Spec{Project: r.Header.Get("X-Myce-Project"), Class: r.Header.Get("X-Myce-Class")}
		validated := s
		if err := normalizeJobClass(&validated); err != nil {
			return nil, err
		}
		ctx = context.WithValue(ctx, fileStoreSubmissionKey{}, s)
	}
	return r.WithContext(ctx), nil
}

// Call under q.mu. A finished attempt may confirm bytes it already sent after
// a lost acknowledgement; replaced attempts may not write at all.
func (q *Queue) fileStoreAttemptJob(ctx context.Context, allocating bool) (*Job, error) {
	r, ok := ctx.Value(fileStoreAttemptKey{}).(fileStoreAttempt)
	if !ok {
		return nil, nil
	}
	j := q.s.Jobs[r.ID]
	if j == nil || j.Attempt != r.Attempt || j.Machine != r.Machine || j.Session != r.Session || cancelled(j) {
		return nil, ErrStale
	}
	if j.State == "succeeded" && !allocating {
		return j, nil
	}
	m := q.s.Machines[r.Machine]
	if j.State != "running" && j.State != "stopping" || m == nil || m.Session != r.Session {
		return nil, ErrStale
	}
	return j, nil
}

func (q *Queue) checkFileStoreAttempt(ctx context.Context) error {
	if ctx.Value(fileStoreAttemptKey{}) == nil {
		return nil
	}
	if err := lockUploadContext(ctx, q.mu.RLock, q.mu.RUnlock); err != nil {
		return err
	}
	defer q.mu.RUnlock()
	_, err := q.fileStoreAttemptJob(ctx, false)
	return err
}

// readStoredFile reads a small stored file, such as checkpoint metadata.
func readStoredFile(s *FileStore, ref FileRef) ([]byte, error) {
	f, err := s.Open(ref)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, ref.SizeBytes))
}

// fileStoreSpaceRefusal reports a refusal that freeing store space relieves.
func fileStoreSpaceRefusal(err error) bool {
	var he *HTTPError
	return errors.As(err, &he) && he.Code == "file_store_capacity"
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

func respondError(w http.ResponseWriter, err error) { respond(w, nil, err) }
