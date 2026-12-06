package myce

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/internal/bytestore"

	"github.com/tus/tusd/v2/pkg/filelocker"
	tus "github.com/tus/tusd/v2/pkg/handler"
)

// FileRef identifies immutable bytes. Names live in a separate manifest.
type FileRef = bytestore.FileRef
type FileManifest = bytestore.FileManifest

func IdentifyFile(path string) (FileRef, error) {
	return bytestore.IdentifyPath(context.Background(), path)
}

func verifyFile(ctx context.Context, path string, ref FileRef) (err error) {
	done := stagingMeasure(ctx, stageVerify)
	defer func() { done(err) }()
	return bytestore.VerifyPath(ctx, path, ref)
}

// FileStore is the queue's content-addressed store with its configured size
// and the share kept for production writes.
type FileStore struct {
	*bytestore.Store
	root              string
	limit             int64
	productionReserve uint64
	locks             tus.Locker
	diskProbe         func(string) (DiskReading, error)
	// stored counts the bytes in blobs/: a walk when the store opens, each
	// sweep's walk, and placements in between. counted closes after the first
	// walk that succeeds; recounting keeps walks from overlapping.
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

// Stored inputs and their results use the queue file store whatever the
// checkpoint mode; FileTransport selects file-store checkpoints.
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
	if err == nil {
		err = PrepareStateRoots(root)
	}
	if err == nil {
		root, err = filepath.EvalSymlinks(root)
	}
	if err == nil {
		err = noModelSymlinks(root, false)
	}
	if err != nil {
		return nil, err
	}
	store, err := bytestore.Open(root, q.clock.Now)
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

// recount replaces the count with walk's total plus what was placed while it
// walked. A placement the walk also saw stays counted twice until the next
// walk, which errs toward refusing.
func (s *FileStore) recount(walk func() (uint64, error)) error {
	s.recounting.Lock()
	defer s.recounting.Unlock()
	before := s.stored.Load()
	walked, err := walk()
	if err != nil {
		return err
	}
	s.stored.Add(walked - before) // Wraps when the count shrinks; the sum is still right.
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
	q.files, q.fileCheckpoints = s, checkpoints
	q.republishReads()
	return nil
}

func WithFileStoreProductionReserve(bytes int64) QueueOption {
	return func(q *Queue) { q.fileStoreProductionReserve = bytes }
}

func (s *FileStore) blob(ref FileRef) string { return s.BlobPath(ref.SHA256) }

// syncDir is the durability barrier for a directory; tests may inject it.
func (s *FileStore) syncDir(dir string) error {
	if s.SyncDir != nil {
		return s.SyncDir(dir)
	}
	return bytestore.SyncDir(dir)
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
	if err != nil || diskErr != nil || disk.TotalBytes == 0 {
		status.Error = "file store capacity unavailable"
		return status
	}
	status.OpenUploadBytes = pending
	status.DiskFreeBytes, status.FloorBytes = disk.FreeBytes, bytestore.DiskFloor(disk.TotalBytes)
	status.volumeFree = disk.FreeBytes - min(disk.FreeBytes, addDiskBytes(status.FloorBytes, pending))
	committed := addDiskBytes(status.UsedBytes, pending)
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
	store, production := q.files, q.productionFileWrite(r)
	q.mu.RUnlock()
	if store == nil {
		return sharedFileStoreUnready()
	}
	return store.admit(r.Context(), need, production)
}

// admit refuses need new bytes past the store's limit or below the disk floor
// (MY-58); only production writes may use the production share. It first
// waits for the stored count, one walk after startup.
func (s *FileStore) admit(ctx context.Context, need uint64, production bool) error {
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
	if need <= free {
		return nil
	}
	if need > status.volumeFree {
		s.blocked.Store(&blockedFileStoreWrite{s.Now(), need})
	}
	return &HTTPError{Status: http.StatusInsufficientStorage, Code: "file_store_capacity", Message: fmt.Sprintf(
		"queue-file-store: need=%d bytes free=%d bytes used=%d bytes disk_free=%d bytes floor=%d bytes production_reserve=%d bytes; files nothing references go when retention ends, or raise --file-store-bytes or free space on the queue volume",
		need, free, status.UsedBytes, status.DiskFreeBytes, status.FloorBytes, status.ProductionReserveBytes)}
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

const (
	attemptOutputUploadPurpose = "attempt-output"
	jobInputUploadPurpose      = "job-input"
	fileImportUploadPurpose    = "import"
)

func (a API) registerFiles(mux *requestMux) {
	q := a.Queue
	mux.HandleFunc("GET /api/files/config", func(w http.ResponseWriter, r *http.Request) { respond(w, FileConfig{q.fileCheckpoints}, nil) })
	if q.files == nil && q.sharedWriter == nil {
		return
	}
	// Clients of the previous release ask for a claim before each input
	// upload. Retention and references keep bytes now, so any claim is good.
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
		var files FileManifest
		if r, ok := fileRoute(w, r); ok && decode(w, r, &files) {
			respondOperation(w, map[string]bool{"ok": true}, q.PreflightFileStore(r, files), "job_spec_invalid")
		}
	})
	mux.HandleFunc(bytestore.UploadPath, func(w http.ResponseWriter, r *http.Request) {
		a.withFileStore(w, r, func(r *http.Request, store *FileStore) { a.uploads(store).ServeHTTP(w, r) })
	})
	blob := func(metadata bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			a.withFileStore(w, r, func(r *http.Request, store *FileStore) {
				store.ServeBlob(w, r, r.PathValue("hash"), metadata, q.expiredBlob,
					func(r *http.Request, _ FileRef) error { return q.checkFileStoreAttempt(r.Context()) }, respondError)
			})
		}
	}
	mux.HandleFunc("GET "+bytestore.BlobPath+"{hash}", blob(false))
	mux.HandleFunc("GET "+bytestore.BlobPath+"{hash}/metadata", blob(true))
	mux.HandleFunc("POST /api/files/checkpoint", a.checkpointHandler)
	mux.HandleFunc("POST /api/files/checkpoint/status", a.checkpointGenerationStatus)
	mux.HandleFunc("POST "+checkpointDirectEndpoint, a.checkpointDirect)
	mux.HandleFunc("GET /api/files/checkpoint/resume/{hash}", a.checkpointGenerationDownload)
}

// withFileStore serves a file route with the current store.
func (a API) withFileStore(w http.ResponseWriter, r *http.Request, serve func(*http.Request, *FileStore)) {
	a.Queue.mu.RLock()
	store := a.Queue.files
	a.Queue.mu.RUnlock()
	if store == nil {
		respond(w, nil, sharedFileStoreUnready())
	} else if r, ok := fileRoute(w, r); ok {
		serve(r, store)
	}
}

// fileRoute reads the attempt or submission a file request declares.
func fileRoute(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	r, err := fileStoreSubmissionRequest(r)
	if err != nil {
		respond(w, nil, reject("job_spec_invalid", err))
	}
	return r, err == nil
}

func (a API) uploads(store *FileStore) bytestore.Uploads {
	q := a.Queue
	return bytestore.Uploads{
		Store: store.Store, Locks: store.locks,
		Authorize: func(r *http.Request, _ FileRef) error { return q.checkFileStoreAttempt(r.Context()) },
		Admit:     func(r *http.Request, ref FileRef) error { return q.admitFileWrite(r, uint64(ref.SizeBytes)) },
		Placed: func(r *http.Request, ref FileRef, fresh bool) (http.Header, error) {
			if fresh {
				store.stored.Add(uint64(ref.SizeBytes))
			}
			// A fresh input placed for a submission is verified for its client.
			if uploadPurpose(r) == jobInputUploadPurpose && r.Context().Value(fileStoreAttemptKey{}) == nil {
				return http.Header{bytestore.VerifiedUploadHeader: {ref.SHA256}}, nil
			}
			return nil, nil
		},
		Error: respondError,
	}
}

func uploadPurpose(r *http.Request) string {
	for _, pair := range strings.Split(r.Header.Get("Upload-Metadata"), ",") {
		if key, value, _ := strings.Cut(strings.TrimSpace(pair), " "); key == "purpose" {
			purpose, _ := base64.StdEncoding.DecodeString(value)
			return string(purpose)
		}
	}
	return ""
}

func respondError(w http.ResponseWriter, err error) { respond(w, nil, err) }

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
	return context.WithValue(ctx, fileStoreAttemptKey{}, fileStoreAttempt{Execution{ID: j.ID, Attempt: j.Attempt}, j.Machine, j.Session})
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
	if project, class := r.Header.Get("X-Myce-Project"), r.Header.Get("X-Myce-Class"); project != "" || class != "" {
		s := Spec{Project: project, Class: class}
		if err := normalizeJobClass(&Spec{Project: project, Class: class}); err != nil {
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
	if m := q.s.Machines[r.Machine]; j.State != "running" && j.State != "stopping" || m == nil || m.Session != r.Session {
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

// verifySubmissionInputs checks a submission's inputs are stored. Filesystem
// calls ignore cancellation, so each queue keeps one slot: a stuck read
// cannot pile up goroutines, and callers stop waiting when they are cancelled.
func verifySubmissionInputs(ctx context.Context, store *FileStore, manifest FileManifest, slot chan struct{}) error {
	select {
	case slot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() {
		defer func() { <-slot }()
		done <- verifySubmissionManifest(ctx, store, manifest)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// The client touched each blob when it confirmed it; once the job commits,
// its reference keeps the bytes.
func verifySubmissionManifest(ctx context.Context, store *FileStore, manifest FileManifest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := manifest.Validate(); err != nil {
		return err
	}
	if store == nil {
		return &HTTPError{Status: 503, Code: "input_blob_unavailable", Message: "queue file store unavailable; retry after storage recovery"}
	}
	for name, ref := range manifest {
		err := store.Has(ref)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		reason := stagingErrorName(err)
		code, status := "input_blob_unavailable", 503
		if errors.Is(err, os.ErrNotExist) {
			code, status = "input_blob_missing", 409
		} else if reason == "identity_mismatch" {
			code, status = "input_blob_corrupt", 409
		}
		return &HTTPError{Status: status, Code: code, Message: fmt.Sprintf("input=%q blob=%s operation=submit_verify error=%s; upload the original input again before submitting", name, ref.SHA256, reason)}
	}
	if err := store.syncDir(filepath.Join(store.root, "blobs")); err != nil {
		return &HTTPError{Status: 503, Code: "input_blob_unavailable", Message: "input verification durability barrier failed: " + stagingErrorName(err)}
	}
	return ctx.Err()
}

// noModelSymlinks refuses a symlink in any component, the configured roots
// included. A missing suffix is allowed only for a path about to be created.
func noModelSymlinks(path string, missing bool) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	current := string(filepath.Separator)
	for _, part := range strings.Split(strings.TrimPrefix(path, current), string(filepath.Separator)) {
		current = filepath.Join(current, part)
		st, err := os.Lstat(current)
		if missing && os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("path contains symlink: %s", current)
		}
	}
	return nil
}

func syncModelDirectory(root string) error {
	return syncModelDirectoryContext(context.Background(), root)
}

// syncModelDirectoryContext syncs every directory below root, reporting
// shared-input progress around each sync.
func syncModelDirectoryContext(ctx context.Context, root string) error {
	return filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if progress := sharedInputProgress(ctx); progress != nil || err != nil || !d.IsDir() {
			return errors.Join(progress, err)
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		if err := errors.Join(syncSharedInput(ctx, f.Sync), f.Close()); err != nil {
			return err
		}
		return sharedInputProgress(ctx)
	})
}
