package myce

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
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

// verifyFile checks a local file against ref as one measured staging phase.
func verifyFile(ctx context.Context, path string, ref FileRef) error {
	measured := stagingMeasure(ctx, stageVerify)
	err := bytestore.VerifyPath(ctx, path, ref)
	measured(err)
	return err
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
	// The bytes in blobs/ are base+placed: placed counts every placement
	// since the store opened, and each walk resets base to its total less
	// what was placed before it began. counted closes after the first walk
	// that succeeds; recounting keeps walks from overlapping.
	base, placed atomic.Uint64
	counted      chan struct{}
	countedOnce  sync.Once
	recounting   sync.Mutex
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

// storedFileResults reports a job whose results go to the queue store:
// stored inputs, ephemeral and file-transport jobs, and any shared input
// that is not an extension's NAS mount.
func (j Job) storedFileResults() bool {
	switch {
	case j.Spec.ephemeral(), j.FileTransport, len(jobInputFiles(&j)) > 0, len(j.Spec.ModelSnapshots) > 0:
		return true
	}
	return slices.ContainsFunc(slices.Collect(maps.Values(j.Spec.SharedInputs)), func(input SharedInput) bool {
		return input.NAS == "" || !j.Spec.extensionJob()
	})
}

// prepareFileStore opens the store at its resolved, symlink-free root and
// counts it in the background: on a network share the walk can take a minute
// (#2144). Admission waits for the count; a failed walk leaves it to a sweep.
func (q *Queue) prepareFileStore(root string, limit int64, reserve uint64) (*FileStore, error) {
	if limit <= 0 || reserve > uint64(limit) {
		return nil, errors.New("file store needs a positive size and a production share no larger than it")
	}
	resolved, err := resolveStateRoot(root)
	if err != nil {
		return nil, err
	}
	store, err := bytestore.Open(resolved, q.clock.Now)
	if err != nil {
		return nil, err
	}
	s := &FileStore{Store: store, root: resolved, limit: limit, productionReserve: reserve,
		locks: q.uploadLocks, diskProbe: workerDiskProbe, counted: make(chan struct{})}
	if s.locks == nil {
		s.locks = filelocker.New(filepath.Join(resolved, "uploads"))
	}
	go func() {
		if err := s.recount(s.Stored); err != nil {
			log.Printf("file store count deferred to the sweep error=%q", err)
		}
	}()
	return s, nil
}

func resolveStateRoot(root string) (string, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if err := PrepareStateRoots(abs); err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	return resolved, noModelSymlinks(resolved, false)
}

// recount rebases the count on a walk. A placement made while it walked
// counts on top, so one the walk also saw counts twice until the next walk,
// which errs toward refusing. The sums wrap, and come out right.
func (s *FileStore) recount(walk func() (uint64, error)) error {
	s.recounting.Lock()
	defer s.recounting.Unlock()
	placedBefore := s.placed.Load()
	total, err := walk()
	if err == nil {
		s.base.Store(total - placedBefore)
		s.countedOnce.Do(func() { close(s.counted) })
	}
	return err
}

func (s *FileStore) used() uint64 { return s.base.Load() + s.placed.Load() }

func (q *Queue) ConfigureFileStore(root string, limit int64, checkpoints bool) error {
	reserve := q.fileStoreProductionReserve
	if reserve < 0 {
		return errors.New("file store needs a positive size and a production share no larger than it")
	}
	store, err := q.prepareFileStore(root, limit, uint64(reserve))
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if moved := q.files != nil && q.files.root != store.root; moved && len(q.bundleReferences()) > 0 {
		return errors.New("bundle storage already bound; select the file store with WithFileStore when opening the queue")
	}
	q.files, q.fileCheckpoints = store, checkpoints
	q.republishReads()
	return nil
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
// A nil store has no status.
func (s *FileStore) capacity() *FileStoreStatus {
	if s == nil {
		return nil
	}
	status := &FileStoreStatus{Store: "queue-file-store", UsedBytes: s.used(),
		LimitBytes: uint64(s.limit), ProductionReserveBytes: s.productionReserve}
	select {
	case <-s.counted:
	default:
		status.Error = "file store capacity unavailable: stored bytes not yet counted"
		return status
	}
	open, openErr := s.Pending()
	disk, diskErr := s.diskProbe(s.root)
	if openErr != nil || diskErr != nil || disk.TotalBytes == 0 {
		status.Error = "file store capacity unavailable"
		return status
	}
	floor := bytestore.DiskFloor(disk.TotalBytes)
	keep := addDiskBytes(floor, open)
	status.OpenUploadBytes, status.DiskFreeBytes, status.FloorBytes = open, disk.FreeBytes, floor
	status.volumeFree = disk.FreeBytes - min(keep, disk.FreeBytes)
	underLimit := status.LimitBytes - min(status.LimitBytes, addDiskBytes(status.UsedBytes, open))
	status.FreeBytes = min(underLimit, status.volumeFree)
	return status
}

// fileStoreObservation feeds the status page; reading it walks no store.
type fileStoreObservation struct{ store *FileStore }

func (v fileStoreObservation) status(context.Context) *FileStoreStatus { return v.store.capacity() }

// writeTarget is the store a file write lands in and whether the request
// may spend the production share there.
func (q *Queue) writeTarget(r *http.Request) (*FileStore, bool, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.files == nil {
		return nil, false, sharedFileStoreUnready()
	}
	return q.files, q.productionFileWrite(r), nil
}

// admitFileWrite refuses need new bytes the store can't hold for this request.
func (q *Queue) admitFileWrite(r *http.Request, need uint64) error {
	if need == 0 {
		return nil
	}
	store, production, err := q.writeTarget(r)
	if err != nil {
		return err
	}
	return store.admit(r.Context(), need, production)
}

// admit refuses need new bytes past the store's limit or the disk floor
// (MY-58); only production writes may spend the production share. It waits
// for the stored count, one walk after startup.
func (s *FileStore) admit(ctx context.Context, need uint64, production bool) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.counted:
	}
	status := s.capacity()
	if status.Error != "" {
		return &HTTPError{Status: http.StatusServiceUnavailable, Code: "file_store_unavailable", Message: "queue-file-store capacity unavailable; retry when storage is healthy"}
	}
	free := status.FreeBytes
	if !production {
		free = status.FreeBytes - min(status.FreeBytes, status.ProductionReserveBytes)
	}
	if need <= free {
		return nil
	}
	if need > status.volumeFree {
		s.blocked.Store(&blockedFileStoreWrite{at: s.Now(), need: need})
	}
	message := fmt.Sprintf("queue-file-store: need=%d bytes free=%d bytes used=%d bytes disk_free=%d bytes floor=%d bytes production_reserve=%d bytes",
		need, free, status.UsedBytes, status.DiskFreeBytes, status.FloorBytes, status.ProductionReserveBytes)
	return &HTTPError{Status: http.StatusInsufficientStorage, Code: "file_store_capacity",
		Message: message + "; files nothing references go when retention ends, or raise --file-store-bytes or free space on the queue volume"}
}

// productionFileWrite reports a write that may use the production share.
// Caller holds q.mu. A write naming no job may, as writes from clients that
// send no identity always could.
func (q *Queue) productionFileWrite(r *http.Request) bool {
	id := fileIdentityOf(r.Context())
	switch {
	case id.attempt != nil:
		j := q.s.Jobs[id.attempt.ID]
		return j != nil && q.priorityMatch(j.Spec).Tier == "production"
	case id.submission != nil:
		s := Spec{Project: id.submission.Project, Class: id.submission.Class}
		s.Class = cmp.Or(s.Class, q.s.Policies[s.Project].DefaultCallPriority)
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
	store, _, err := q.writeTarget(r)
	if err != nil {
		return err
	}
	missing := map[string]uint64{}
	for _, ref := range files {
		if _, counted := missing[ref.SHA256]; !counted && store.Has(ref) != nil {
			missing[ref.SHA256] = uint64(ref.SizeBytes)
		}
	}
	var need uint64
	for _, size := range missing {
		need = addDiskBytes(need, size)
	}
	return q.admitFileWrite(r, need)
}

const filePreflightPath = "/api/files/preflight"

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
	mux.HandleFunc("POST "+filePreflightPath, func(w http.ResponseWriter, r *http.Request) {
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
					func(r *http.Request, _ FileRef) error { return q.checkFileStoreAttempt(r.Context()) }, respond)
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
				store.placed.Add(uint64(ref.SizeBytes))
			}
			// The queue verified a submission's input for its client.
			meta, _ := bytestore.UploadMetadata(r.Header.Get("Upload-Metadata"))
			if meta["purpose"] == jobInputUploadPurpose && fileIdentityOf(r.Context()).attempt == nil {
				return http.Header{bytestore.VerifiedUploadHeader: {ref.SHA256}}, nil
			}
			return nil, nil
		},
		Respond: respond,
	}
}

// A file request names the attempt it writes for, or the submission whose
// input it uploads with the claim earlier queues issued. It travels in
// headers and request contexts.
type fileStoreSubmissionKey struct{}
type fileStoreAttemptKey struct{}
type fileInputClaimKey struct{}

type fileStoreAttempt struct {
	Execution
	Machine string `json:"machine"`
	Session string `json:"session"`
}

type fileSubmission struct{ Project, Class string }

type fileIdentity struct {
	attempt    *fileStoreAttempt
	submission *fileSubmission
	claim      string
}

func fileIdentityOf(ctx context.Context) fileIdentity {
	var id fileIdentity
	if a, ok := ctx.Value(fileStoreAttemptKey{}).(fileStoreAttempt); ok {
		id.attempt = &a
	}
	if s, ok := ctx.Value(fileStoreSubmissionKey{}).(fileSubmission); ok {
		id.submission = &s
	}
	id.claim, _ = ctx.Value(fileInputClaimKey{}).(string)
	return id
}

// WithFileStoreSubmission names the submission an input upload belongs to.
func WithFileStoreSubmission(ctx context.Context, s Spec) context.Context {
	return fileSubmission{s.Project, jobClass(s)}.into(ctx)
}

func (s fileSubmission) into(ctx context.Context) context.Context {
	return context.WithValue(ctx, fileStoreSubmissionKey{}, s)
}

func withFileStoreAttempt(ctx context.Context, j Job) context.Context {
	attempt := fileStoreAttempt{Machine: j.Machine, Session: j.Session}
	attempt.ID, attempt.Attempt = j.ID, j.Attempt
	return context.WithValue(ctx, fileStoreAttemptKey{}, attempt)
}

// fileStoreSubmissionHeaders writes the context's file identity to r.
func fileStoreSubmissionHeaders(ctx context.Context, r *http.Request) {
	id := fileIdentityOf(ctx)
	if id.claim != "" {
		r.Header.Set("X-Myce-Input-Claim", id.claim)
	}
	if s := id.submission; s != nil {
		r.Header.Set("X-Myce-Project", s.Project)
		r.Header.Set("X-Myce-Class", s.Class)
	}
	if id.attempt != nil {
		encoded, _ := json.Marshal(id.attempt)
		r.Header.Set("X-Myce-File-Attempt", string(encoded))
	}
}

// fileStoreSubmissionRequest reads a request's file identity into its
// context, refusing a malformed attempt or an invalid class.
func fileStoreSubmissionRequest(r *http.Request) (*http.Request, error) {
	ctx := r.Context()
	if encoded := r.Header.Get("X-Myce-File-Attempt"); encoded != "" {
		var attempt fileStoreAttempt
		if err := json.Unmarshal([]byte(encoded), &attempt); err != nil {
			return nil, err
		}
		ctx = context.WithValue(ctx, fileStoreAttemptKey{}, attempt)
	}
	s := fileSubmission{r.Header.Get("X-Myce-Project"), r.Header.Get("X-Myce-Class")}
	if s != (fileSubmission{}) {
		if err := normalizeJobClass(&Spec{Project: s.Project, Class: s.Class}); err != nil {
			return nil, err
		}
		ctx = s.into(ctx)
	}
	return r.WithContext(ctx), nil
}

// fileStoreAttemptJob returns the job of the attempt a request names, or
// ErrStale once a newer attempt, machine session or cancellation replaced
// it. A succeeded attempt may still confirm bytes it sent before a lost
// acknowledgement, but not allocate new ones. Caller holds q.mu.
func (q *Queue) fileStoreAttemptJob(ctx context.Context, allocating bool) (*Job, error) {
	named := fileIdentityOf(ctx).attempt
	if named == nil {
		return nil, nil
	}
	j := q.s.Jobs[named.ID]
	if j == nil || cancelled(j) || j.Attempt != named.Attempt || j.Machine != named.Machine || j.Session != named.Session {
		return nil, ErrStale
	}
	confirming := j.State == "succeeded" && !allocating
	machine := q.s.Machines[named.Machine]
	live := (j.State == "running" || j.State == "stopping") && machine != nil && machine.Session == named.Session
	if !confirming && !live {
		return nil, ErrStale
	}
	return j, nil
}

// checkFileStoreAttempt refuses a stale attempt's file request, waiting for
// the queue lock only as long as the request lives.
func (q *Queue) checkFileStoreAttempt(ctx context.Context) error {
	if fileIdentityOf(ctx).attempt == nil {
		return nil
	}
	if err := lockUploadContext(ctx, q.mu.RLock, q.mu.RUnlock); err != nil {
		return err
	}
	_, err := q.fileStoreAttemptJob(ctx, false)
	q.mu.RUnlock()
	return err
}

// readSmall reads a small stored file, such as checkpoint metadata.
func (s *FileStore) readSmall(ref FileRef) ([]byte, error) {
	f, err := s.Open(ref)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data := make([]byte, ref.SizeBytes)
	_, err = io.ReadFull(f, data)
	return data, err
}

// verifySubmissionInputs checks a submission's inputs are stored. Filesystem
// calls ignore cancellation, so each queue has one slot: a stuck read cannot
// pile up goroutines, and a cancelled caller stops waiting for it.
func verifySubmissionInputs(ctx context.Context, store *FileStore, manifest FileManifest, slot chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case slot <- struct{}{}:
	}
	result := make(chan error, 1)
	go func() {
		err := verifySubmissionManifest(ctx, store, manifest)
		<-slot
		result <- err
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-result:
		return err
	}
}

// verifySubmissionManifest checks each input is stored, then syncs the blob
// directory. The client touched each blob when it confirmed it; once the job
// commits, its reference keeps the bytes.
func verifySubmissionManifest(ctx context.Context, store *FileStore, manifest FileManifest) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := manifest.Validate(); err != nil {
		return err
	}
	if store == nil {
		return &HTTPError{Status: 503, Code: "input_blob_unavailable", Message: "queue file store unavailable; retry after storage recovery"}
	}
	for _, name := range slices.Sorted(maps.Keys(manifest)) {
		if err := submittedBlob(ctx, store, name, manifest[name]); err != nil {
			return err
		}
	}
	if err := store.SyncBlobs(); err != nil {
		return &HTTPError{Status: 503, Code: "input_blob_unavailable", Message: "input verification durability barrier failed: " + stagingErrorName(err)}
	}
	return ctx.Err()
}

// submittedBlob refuses an input whose bytes are not stored, naming whether
// the client must upload it again.
func submittedBlob(ctx context.Context, store *FileStore, name string, ref FileRef) error {
	err := store.Has(ref)
	if err == nil || ctx.Err() != nil {
		return cmp.Or(ctx.Err(), err)
	}
	reason := stagingErrorName(err)
	failure := &HTTPError{Status: 503, Code: "input_blob_unavailable"}
	switch {
	case errors.Is(err, os.ErrNotExist):
		failure.Status, failure.Code = 409, "input_blob_missing"
	case reason == "identity_mismatch":
		failure.Status, failure.Code = 409, "input_blob_corrupt"
	}
	failure.Message = fmt.Sprintf("input=%q blob=%s operation=submit_verify error=%s; upload the original input again before submitting", name, ref.SHA256, reason)
	return failure
}

// noModelSymlinks refuses a symlink in any component of path, configured
// roots included. With missing, the path may end in components that do not
// exist yet, for a cache path about to be created.
func noModelSymlinks(path string, missing bool) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	parts := strings.Split(abs, string(filepath.Separator))
	for i := 2; i <= len(parts); i++ {
		prefix := string(filepath.Separator) + filepath.Join(parts[1:i]...)
		info, err := os.Lstat(prefix)
		switch {
		case missing && os.IsNotExist(err):
			return nil
		case err != nil:
			return err
		case info.Mode()&os.ModeSymlink != 0:
			return fmt.Errorf("path contains symlink: %s", prefix)
		}
	}
	return nil
}

// syncModelDirectoryContext syncs every directory below root, reporting
// shared-input progress around each sync.
func syncModelDirectoryContext(ctx context.Context, root string) error {
	return filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if stalled := sharedInputProgress(ctx); stalled != nil {
			return stalled
		}
		if err != nil || !entry.IsDir() {
			return err
		}
		dir, err := os.Open(path)
		if err != nil {
			return err
		}
		synced := syncSharedInput(ctx, dir.Sync)
		if err := errors.Join(synced, dir.Close()); err != nil {
			return err
		}
		return sharedInputProgress(ctx)
	})
}
