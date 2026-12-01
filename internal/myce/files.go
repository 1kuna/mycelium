package myce

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"os"
	"path/filepath"
	"strconv"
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
type FileRef struct {
	SHA256    string `json:"sha256" yaml:"sha256"`
	SizeBytes int64  `json:"size_bytes" yaml:"size_bytes"`
}
type FileManifest map[string]FileRef

func (f FileRef) validate() error {
	return filestore.Ref(f).Validate()
}
func (m FileManifest) validate() error {
	files := make([]ModelFile, 0, len(m))
	for name, f := range m {
		if err := f.validate(); err != nil {
			return err
		}
		if !safeRelative(name) {
			return errors.New("file manifest requires clean relative names")
		}
		files = append(files, ModelFile{Path: name, SHA256: f.SHA256, SizeBytes: f.SizeBytes})
	}
	if len(files) == 0 {
		return nil
	}
	_, _, err := ModelFilesIdentity(files)
	return err
}
func IdentifyFile(path string) (FileRef, error) {
	return identifyFileContext(context.Background(), path)
}

func identifyFileContext(ctx context.Context, path string) (FileRef, error) {
	ref, err := filestore.IdentifyPath(ctx, path)
	return FileRef(ref), err
}

// IdentifyOpenFile hashes a regular file through its already-open handle.
func IdentifyOpenFile(ctx context.Context, f *os.File) (FileRef, error) {
	ref, err := filestore.IdentifyOpen(ctx, f)
	return FileRef(ref), err
}
func verifyFile(ctx context.Context, path string, ref FileRef) (verifyErr error) {
	done := stagingMeasure(ctx, stageVerify)
	defer func() { done(verifyErr) }()
	if err := ref.validate(); err != nil {
		return err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return err
	}
	path = filepath.Join(parent, filepath.Base(path))
	if err := noModelSymlinks(path, false); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return errors.New("file must be regular")
	}
	if st.Size() != ref.SizeBytes {
		return filestore.ErrIntegrity
	}
	actual, err := filestore.Copy(ctx, io.Discard, contextReader{ctx, f}, ref.SizeBytes)
	if err == nil && FileRef(actual) != ref {
		err = filestore.ErrIntegrity
	}
	return err
}

type FileStore struct {
	inputClaim                  func(context.Context, FileRef, bool) (context.Context, error)
	unidentifiedReserveAdmitted atomic.Uint64
	checkAttempt                func(context.Context) error
	productionReserve           uint64
	admit                       func(context.Context, FileStoreStatus, map[string]storedPayload, FileManifest, uint64, uint64) (uint64, error)
	reservedOutputs             func(map[string]storedPayload, ...context.Context) uint64
	diskProbe                   func(string) (DiskReading, error)
	controlFiles                controlStorageFiles
	root                        string
	limit                       int64
	mu                          sync.Mutex // In-memory creations only.
	collectionMu                sync.Mutex // collection only; never held with q.mu or for I/O.
	collection                  FileCollectionStatus
	legacyUnclaimedUploads      map[string]bool // Initialized off-lock by the first upload collection pass.
	pressure                    atomic.Pointer[blockedFileStoreWrite]
	uploadFilesMu               sync.RWMutex
	inventory                   *fileInventory // Shared members only; nil walks per snapshot.
	inventoryWalks              atomic.Uint64
	creations                   map[string]*uploadCreation
	allocationGeneration        uint64
	completedAllocations        map[string]completedAllocation
	capacitySnapshots           map[*fileCapacitySnapshot]bool
	admitCreation               func(context.Context, *fileCapacitySnapshot, FileRef) (uint64, error)
	explainRefusal              func(context.Context, error) error
	uploadLocker                tus.Locker
	syncDir                     func(string) error                // Durability failure injection.
	beforeTrash                 func(string)                      // Fixtures may block a collector's move.
	claimLstat                  func(string) (os.FileInfo, error) // Fixtures may block claim metadata reads.
	claimReleaseObservations    sync.Map                          // Digest to *atomic.Bool, only during a release probe.
	link                        func(string, string) error        // Fixtures may refuse hard links; nil is os.Link.
	expired                     func(string, ...context.Context) bool
	publication                 jobfiles.Custody
	lifecycle                   *sync.RWMutex
	clock                       Clock
	recordUpload                func(hash, purpose string, created bool, contexts ...context.Context) error
	publishUpload               func(context.Context, string, string) error
	recordBundle                func(hash string, created bool, contexts ...context.Context) error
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
	if j.Spec.ephemeral() || j.Spec.OutputDelivery == asyncNAS || j.FileTransport || len(jobInputFiles(&j))+len(j.Spec.ModelSnapshots) > 0 {
		return true
	}
	for _, input := range j.Spec.SharedInputs {
		if !j.Spec.extensionJob() || input.NAS == "" {
			return true
		}
	}
	return false
}

func (q *Queue) prepareFileStore(root string, limit int64, reserve uint64, controlFiles controlStorageFiles) (*FileStore, error) {
	if limit > 0 && reserve > uint64(limit) {
		return nil, errors.New("file store production reserve must be between zero and the store limit")
	}
	if limit <= 0 {
		return nil, errors.New("file store limit must be positive")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err = PrepareStateRoots(root); err != nil {
		return nil, err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	if err = noModelSymlinks(root, false); err != nil {
		return nil, err
	}
	for _, dir := range []string{root, filepath.Join(root, "blobs"), filepath.Join(root, "uploads"), filepath.Join(root, "trash")} {
		if err = os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
	}
	s := &FileStore{inputClaim: q.inputClaimContext, checkAttempt: q.checkFileStoreAttempt, productionReserve: reserve, admit: q.admitFileUpload, admitCreation: q.admitFileCreation, explainRefusal: q.explainFileStoreRefusal, reservedOutputs: q.reservedOutputBytes, root: root, limit: limit, syncDir: syncWorkerDir, expired: q.expiredBlob, lifecycle: &q.fileLifecycle, clock: q.clock, recordUpload: q.recordFileUpload, publishUpload: q.publishFileUpload, recordBundle: q.recordBundleUpload}
	s.controlFiles = controlFiles
	if q.sharedWriter != nil {
		s.inventory = &fileInventory{dirty: map[string]bool{}}
	}
	s.uploadLocker = filelocker.New(filepath.Join(s.root, "uploads"))
	if q.uploadLocks != nil {
		s.uploadLocker = q.uploadLocks
	}
	return s, nil
}

// withUploadLocks gives a shared member's turn the member's upload locks.
func withUploadLocks(locks tus.Locker) QueueOption {
	return func(q *Queue) { q.uploadLocks = locks }
}

func (q *Queue) controlStorageFiles() controlStorageFiles {
	if q.lock == nil {
		return controlStorageFiles{}
	}
	database := strings.TrimSuffix(q.lock.Name(), ".lock")
	return controlStorageFiles{database: database, wal: database + "-wal", shared: database + "-shm"}
}

func (q *Queue) ConfigureFileStore(root string, limit int64, checkpoints bool) error {
	if q.fileStoreProductionReserve < 0 {
		return errors.New("file store production reserve must be between zero and the store limit")
	}
	s, err := q.prepareFileStore(root, limit, uint64(q.fileStoreProductionReserve), q.controlStorageFiles())
	if err != nil {
		return err
	}
	root = s.root
	q.fileLifecycle.RLock()
	defer q.fileLifecycle.RUnlock()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.files != nil && q.files.root != root && len(q.bundleReferences()) > 0 {
		return errors.New("bundle storage already bound; select the file store with WithFileStore when opening the queue")
	}
	if q.files != nil && q.files.root != root {
		for _, j := range q.s.Jobs {
			if deliveryPending(j) || j.Spec.OutputDelivery == asyncNAS && !terminal(j.State) {
				return errors.New("asynchronous output custody binds the file store; keep its root unchanged")
			}
		}
	}
	q.files = s
	q.fileCheckpoints = checkpoints
	q.republishReads()
	return nil
}
func (s *FileStore) blob(ref FileRef) string { return filepath.Join(s.root, "blobs", ref.SHA256) }

// Publication/HEAD callers hold lifecycle.RLock. Refresh even deduplicated
// bytes: they may be about to acquire a new job or attempt reference.
func (s *FileStore) refreshBlob(path string, contexts ...context.Context) error {
	defer s.changed(path)
	now := s.clock.Now()
	if err := os.Chtimes(path, now, now); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func (s *FileStore) uploadInputClaim(ctx context.Context, ref FileRef, allocate bool) (context.Context, error) {
	// The attempt was checked at admission, and creation rechecks it before
	// reserving bytes. An attempt with no input claim has no claim to validate.
	if ctx.Value(fileStoreAttemptKey{}) != nil && ctx.Value(fileInputClaimKey{}) == nil {
		return ctx, ctx.Err()
	}
	return s.inputClaim(ctx, ref, allocate)
}

func (a API) registerFiles(mux *requestMux) {
	mux.HandleFunc("GET /api/files/config", func(w http.ResponseWriter, r *http.Request) { respond(w, FileConfig{a.Queue.fileCheckpoints}, nil) })
	if a.Queue.files == nil && a.Queue.sharedWriter == nil {
		return
	}
	mux.HandleFunc("POST /api/files/input-claims", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Project string  `json:"project"`
			Class   string  `json:"class,omitempty"`
			File    FileRef `json:"file"`
		}
		if !decode(w, r, &request) {
			return
		}
		claim, err := a.Queue.claimFileInput(r.Context(), Spec{Project: request.Project, Class: request.Class}, request.File)
		respondOperation(w, claim, err, "job_spec_invalid")
	})
	mux.HandleFunc("POST /api/files/preflight", func(w http.ResponseWriter, r *http.Request) {
		var err error
		r, err = fileStoreSubmissionRequest(r)
		if err != nil {
			respond(w, nil, reject("job_spec_invalid", err))
			return
		}
		var files FileManifest
		if !decode(w, r, &files) {
			return
		}
		respondOperation(w, map[string]bool{"ok": true}, a.Queue.PreflightFileStore(r.Context(), files), "job_spec_invalid")
	})
	mux.HandleFunc("/api/files/uploads/", func(w http.ResponseWriter, r *http.Request) {
		started := a.Queue.clock.Now()
		a.Queue.reportUploadQueueService(w, r)
		a.serveJobFilesUpload(w, r)
		a.Queue.recordUploadService(r.Method, a.Queue.clock.Now().Sub(started))
	})
	mux.HandleScopedFunc("GET /api/files/blobs/{hash}", queueRead, func(w http.ResponseWriter, r *http.Request) {
		if err := a.Queue.authorizeScopedBlob(r.Context(), r.PathValue("hash")); err != nil {
			respond(w, nil, err)
			return
		}
		a.serveJobFilesBlob(w, r, r.PathValue("hash"))
	})
	mux.HandleFunc("GET /api/files/blobs/{hash}/metadata", func(w http.ResponseWriter, r *http.Request) {
		a.serveJobFilesBlob(w, r, r.PathValue("hash")+"/metadata")
	})
	mux.HandleFunc("POST /api/files/checkpoint", a.checkpointHandler)
	mux.HandleFunc("POST /api/files/checkpoint/status", a.checkpointGenerationStatus)
	mux.HandleFunc("GET /api/files/checkpoint/resume/{hash}", a.checkpointGenerationDownload)
}

// File transfers have no whole-request deadline. Each direction learns its
// own byte service time. Upload responses also use measured queue service and
// pressure; other pre-header verification remains bounded by the owner.
var errFileTransferStalled = errors.New("file transfer stalled")

// Record the failed phase before HTTP proxy wrapping or timeout normalization.
// Only a completed dial reports this; a live transfer's idle expiry cannot.
var errFileTransferDial = errors.New("file transfer dial failed")
var errFileTransferLocal = errors.New("local download storage failed")

func (c Client) fileTimeout(_ int64) time.Duration { return c.transferIdle }

// Per-operation evidence spans the tus HEAD/POST/PATCH exchange of one upload
// (or one result's files), not unrelated uploads. Each route (create, chunk)
// learns its own response latency: the wait between handing the last body byte
// to the kernel and the response headers. Four measured latencies retain the
// existing jitter allowance, and the body's transfer time at the slowest
// measured throughput covers bytes still buffered on the way to the server when
// that wait starts. A route with no completed response yet uses the same
// server's other upload route. RFC 6298 sections 2.1/2.4 specify a one-second
// initial/minimum TCP retransmission timer: a faster socket copy cannot justify
// declaring a dead peer before it has an opportunity to retransmit, and with no
// measurement at all it is the protocol's initial estimate. Retry-After is a
// server signal, not a throughput estimate. The owner's context can always end
// the operation.
//
// An abandoned response is not a latency sample (Karn's algorithm): it only
// says the server took longer than the window. Like RFC 6298 section 5.5, each
// consecutive abandonment doubles that route's window until a response
// completes. Without new evidence the doubling stops at RFC 6298's 60-second
// maximum (section 2.5), so a silent server is given up within
// max(measured window, 60s) per request instead of a window that compounds on
// its own timeouts (#2165).
type uploadTiming struct {
	mu       sync.Mutex
	latency  map[string]time.Duration // Slowest completed response wait per route.
	timeouts map[string]int           // Consecutive abandoned responses per route.
	perByte  float64                  // Slowest completed body transfer, nanoseconds per byte.
	pressure time.Duration
	progress time.Time // Last accepted upload body (2xx POST or PATCH with bytes).
	bodyRead time.Time // Local streaming activity, used only to pace retries.
}

const rfc6298MaxRTO = 60 * time.Second

// A durable acknowledgement through the same queue writer is evidence for an
// upload route that has not completed yet, never for one that has.
const durableAckRoute = "ack"

// uploadRoute names the upload requests that learn a response window.
func uploadRoute(method string) string {
	if method == http.MethodPost || method == http.MethodPatch {
		return method
	}
	return ""
}

// completed records an answered request. latency is zero when the response
// arrived before the body ended or was covered by verification progress.
func (t *uploadTiming) completed(route string, latency time.Duration, body int64, sending time.Duration, pressure time.Duration, accepted bool, now time.Time) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pressure = max(t.pressure, pressure)
	if route == "" {
		return
	}
	if t.latency == nil {
		t.latency, t.timeouts = map[string]time.Duration{}, map[string]int{}
	}
	delete(t.timeouts, route)
	if latency > 0 {
		t.latency[route] = max(t.latency[route], latency)
	}
	if body > 0 && sending > 0 {
		t.perByte = max(t.perByte, float64(sending)/float64(body))
	}
	if accepted && body > 0 {
		t.progress = now
	}
}

func (t *uploadTiming) abandoned(route string) {
	if t == nil || route == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.timeouts == nil {
		t.latency, t.timeouts = map[string]time.Duration{}, map[string]int{}
	}
	t.timeouts[route]++
}

// lastProgress is when the server last accepted upload bytes.
func (t *uploadTiming) lastProgress() time.Time {
	if t == nil {
		return time.Time{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.progress
}

func (t *uploadTiming) noteBodyRead(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.bodyRead = now
}

func (t *uploadTiming) lastRetryProgress() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.bodyRead.After(t.progress) {
		return t.bodyRead
	}
	return t.progress
}

// window is the response wait for route after body bytes were sent.
func (t *uploadTiming) window(route string, body int64) time.Duration {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	latency, known := t.latency[route]
	if !known {
		for _, other := range t.latency {
			latency = max(latency, other)
		}
	}
	transfer := time.Duration(min(float64(math.MaxInt64/2), t.perByte*float64(max(0, body))))
	measured := growDuration(growDuration(latency))
	measured += min(transfer, time.Duration(math.MaxInt64)-measured)
	window := max(clientRecoveryPeriod, measured, t.pressure)
	backoff := window
	for range t.timeouts[route] {
		if backoff >= rfc6298MaxRTO {
			break
		}
		backoff = growDuration(backoff)
	}
	return max(window, min(backoff, rfc6298MaxRTO))
}

type fileTransferConn struct {
	net.Conn
	timing                      *uploadTiming
	route                       string        // Upload route whose latency this response learns.
	sent                        atomic.Int64  // Body bytes written after the request headers.
	idle                        time.Duration // Explicit test/owner override; zero learns from progress.
	clock                       Clock
	readProgress, writeProgress transferProgress
	reading, writing            *atomic.Bool
	awaiting                    *atomic.Bool
	queueService                time.Duration // Protected by deadlineMu, scoped to response headers.
	deadlineMu                  sync.Mutex
}

// Thirty seconds allows nearly three times the measured production p95 mutex
// wait of 11 seconds while bounding the time a silent queue can hold an upload.
// It bounds only the server's hint: the client's own measured window stands.
const maxHintedUploadResponseWindow = 30 * time.Second

func (c *fileTransferConn) responseWindow() time.Duration {
	window := max(c.idle, c.timing.window(c.route, c.sent.Load()))
	if c.queueService > 0 {
		window = max(window, min(maxHintedUploadResponseWindow, growDuration(growDuration(c.queueService))))
	}
	return window
}

// progressFloor is the shortest no-progress window this request's measured
// service allows while bytes are still moving.
func (c *fileTransferConn) progressFloor() time.Duration {
	return c.timing.window(c.route, 0)
}

func (c *fileTransferConn) deadline(read bool, bytes int) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	idle := c.idle
	if idle == 0 {
		if read {
			if c.reading == nil || c.reading.Load() {
				idle = max(c.readProgress.window(bytes), c.progressFloor())
			} else if c.awaiting != nil && c.awaiting.Load() {
				idle = c.responseWindow()
			}
		} else if c.writing == nil || c.writing.Load() {
			idle = max(c.writeProgress.window(bytes), c.progressFloor())
		}
	}
	end := time.Time{}
	if idle > 0 {
		clock := c.clock
		if clock == nil {
			clock = RealClock{}
		}
		end = clock.Now().Add(idle)
	}
	if c.idle > 0 {
		return c.SetDeadline(end)
	}
	if read {
		return c.SetReadDeadline(end)
	}
	return c.SetWriteDeadline(end)
}

// Serialize with deadline's phase check AND socket update; otherwise a reader
// that saw the old phase can clear the newly armed response deadline.
func (c *fileTransferConn) awaitResponse() {
	c.awaiting.Store(true)
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.armResponseDeadline()
}

func (c *fileTransferConn) noteQueueService(service time.Duration) {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.queueService = max(c.queueService, service)
	// The peer can send its hint before we finish transmitting the body.
	// WroteRequest will use the saved hint when it arms the deadline.
	if c.awaiting.Load() {
		c.armResponseDeadline()
	}
}

func (c *fileTransferConn) armResponseDeadline() {
	clock := c.clock
	if clock == nil {
		clock = RealClock{}
	}
	c.SetReadDeadline(clock.Now().Add(c.responseWindow()))
}

func (c *fileTransferConn) Read(p []byte) (int, error) {
	if err := c.deadline(true, len(p)); err != nil {
		return 0, err
	}
	clock := c.clock
	if clock == nil {
		clock = RealClock{}
	}
	started := clock.Now()
	n, err, waited := fileSocketSome(c.Conn, p, false)
	if c.reading == nil || c.reading.Load() {
		now := clock.Now()
		c.readProgress.record(now, now.Sub(started), n, waited)
	}
	if err != nil {
		window := max(c.idle, c.readProgress.window(len(p)), c.progressFloor())
		if c.awaiting != nil && c.awaiting.Load() && c.reading != nil && !c.reading.Load() {
			c.deadlineMu.Lock()
			window = c.responseWindow()
			c.deadlineMu.Unlock()
		}
		return n, fileTransferTimeout(err, window)
	}
	return n, nil
}
func (c *fileTransferConn) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		if err := c.deadline(false, len(p)); err != nil {
			return total, err
		}
		clock := c.clock
		if clock == nil {
			clock = RealClock{}
		}
		started := clock.Now()
		n, err, waited := fileSocketSome(c.Conn, p, true)
		if c.writing == nil || c.writing.Load() {
			now := clock.Now()
			c.writeProgress.record(now, now.Sub(started), n, waited)
			c.sent.Add(int64(n))
		}
		total += n
		p = p[n:]
		if err != nil {
			var timeout net.Error
			if n > 0 && errors.As(err, &timeout) && timeout.Timeout() {
				continue
			}
			return total, fileTransferTimeout(err, max(c.idle, c.writeProgress.window(len(p)), c.progressFloor()))
		}
		if n == 0 {
			return total, io.ErrNoProgress
		}
	}
	return total, nil
}

func fileTransferTimeout(err error, idle time.Duration) error {
	// Dial completion is definitive reachability evidence, not an idle body
	// expiry. Preserve its identity through every transport wrapper so the
	// preparation owner can end a real outage rather than resume forever.
	var dial *net.OpError
	if errors.Is(err, errFileTransferDial) || errors.As(err, &dial) && dial.Op == "dial" {
		return err
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return fmt.Errorf("%w: no network progress for %s", errFileTransferStalled, idle)
	}
	return err
}

// Custom hooks can perform TLS setup themselves, outside our socket wrapper.
// Bound setup separately from transfer progress. A legacy hook cannot be
// cancelled, so close its late result; its goroutine lasts until it returns.
func fileTransferDial(ctx context.Context, idle time.Duration, dial func(context.Context) (net.Conn, error)) (net.Conn, error) {
	if idle > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, idle)
		defer cancel()
	}
	type result struct {
		conn net.Conn
		err  error
	}
	done := make(chan result)
	go func() {
		conn, err := dial(ctx)
		select {
		case done <- result{conn, err}:
		case <-ctx.Done():
			if conn != nil {
				conn.Close()
			}
		}
	}()
	select {
	case r := <-done:
		return r.conn, fileTransferTimeout(r.err, idle)
	case <-ctx.Done():
		return nil, fileTransferTimeout(ctx.Err(), idle)
	}
}

// size is the full blob the queue may verify before replying; 0 when none.
// Retry reads only: PATCH offsets and arbitrary mutations require their
// caller's reconciliation protocol, never an implicit replay.
func (c Client) fileRequest(ctx context.Context, method, path string, body io.Reader, headers map[string]string, sizes ...int64) (*http.Response, error) {
	done := c.publication.request(c.clock(), method, path)
	defer done()
	pace := ClientPace{}
	for {
		started := c.clock().Now()
		response, err := c.fileRequestOnce(ctx, method, path, body, headers, sizes...)
		if c.singleAttempt || err != nil || method != "GET" && method != "HEAD" || response.StatusCode != 429 && response.StatusCode != 503 || response.Header.Get("X-Myce-Error-Code") != "" {
			return response, err
		}
		failure := &HTTPError{Status: response.StatusCode, RetryAfter: retryAfter(response.Header.Get("Retry-After"), c.clock().Now())}
		response.Body.Close()
		pace.Observe(c.clock().Now().Sub(started), false)
		if err := c.pause(ctx, pace.Delay(c.clock().Now(), time.Time{}, failure, c.Jitter)); err != nil {
			return nil, err
		}
	}
}

func (c Client) fileRequestOnce(ctx context.Context, method, path string, body io.Reader, headers map[string]string, sizes ...int64) (*http.Response, error) {
	c = c.queueRequestClient()
	var size int64
	if len(sizes) != 0 {
		size = sizes[0]
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, body)
	if err != nil {
		return nil, err
	}
	var reading, writing, awaiting atomic.Bool
	var progressConn atomic.Pointer[fileTransferConn]
	var verificationReads, publicationSteps uint64 // Steps are a subset of the reported operations.
	var wroteHeaders, wroteRequest atomic.Int64    // Injected-clock UnixNano.
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		Got1xxResponse: func(code int, header textproto.MIMEHeader) error {
			if code != http.StatusProcessing {
				return nil
			}
			if header.Get(uploadFinalizingHeader) == "1" {
				if conn := progressConn.Load(); conn != nil && conn.timing != nil {
					conn.awaitResponse()
				}
				return nil
			}
			if raw := header.Get(uploadQueueServiceHeader); raw != "" {
				service, err := time.ParseDuration(raw)
				if err != nil || service <= 0 {
					return errors.New("invalid upload queue service duration")
				}
				if conn := progressConn.Load(); conn != nil && conn.timing != nil && conn.idle == 0 {
					conn.noteQueueService(service)
				}
				return nil
			}
			if header.Get("X-Myce-Verification-Reads") == "" {
				return nil
			}
			reads, err := strconv.ParseUint(header.Get("X-Myce-Verification-Reads"), 10, 64)
			if err != nil || reads <= verificationReads {
				return errors.New("invalid upload verification progress")
			}
			steps := uint64(0)
			if raw := header.Get(publicationStepsHeader); raw != "" {
				if steps, err = strconv.ParseUint(raw, 10, 64); err != nil || steps > reads || steps < publicationSteps {
					return errors.New("invalid upload publication progress")
				}
			}
			verificationReads, publicationSteps = reads, steps
			if conn := progressConn.Load(); conn != nil && conn.timing != nil {
				conn.awaitResponse()
			}
			return nil
		},
		WroteHeaders: func() {
			wroteHeaders.Store(c.clock().Now().UnixNano())
			writing.Store(true)
		},
		WroteRequest: func(httptrace.WroteRequestInfo) {
			wroteRequest.Store(c.clock().Now().UnixNano())
			writing.Store(false)
			awaiting.Store(true)
			// net/http reads the response concurrently with uploading the body.
			// Arm the header wait only after the last body byte, so a long but
			// progressing upload never spends its response-service window.
			if conn := progressConn.Load(); conn != nil && conn.timing != nil {
				conn.awaitResponse()
			}
		},
	}))
	fileStoreSubmissionHeaders(ctx, req)
	req.Header.Set("Authorization", "Bearer "+c.Token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	uploading := method == "PATCH" || method == "POST" && req.Header.Get("Content-Type") == "application/offset+octet-stream"
	// A bodyless create is the same route as a creation-with-upload: its
	// latency is evidence for both, though only requests with bodies are timed.
	route := uploadRoute(method)
	if uploading && c.uploadTiming != nil {
		// Four actual-read reports fit inside the learned idle window. This
		// keeps full-blob verification distinct from a stalled network peer.
		req.Header.Set("X-Myce-Upload-Progress", (max(c.transferIdle, c.uploadTiming.window(route, 0)) / 4).String())
		req.Header.Set(uploadFinalizingHeader, "1")
		if c.transferIdle == 0 {
			req.Header.Set(uploadQueueServiceHeader, "1")
		}
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{}
	}
	local := *hc
	local.Timeout = 0
	local.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	base := local.Transport
	if base == nil {
		// Own the dial path so file deadlines do not depend on API transport defaults.
		base = &http.Transport{Proxy: http.ProxyFromEnvironment}
	}
	if transport, ok := base.(*http.Transport); ok {
		transport = transport.Clone()
		idle := c.fileTimeout(size)
		dial := transport.DialContext
		if dial == nil {
			if legacy := transport.Dial; legacy != nil {
				dial = func(_ context.Context, network, addr string) (net.Conn, error) {
					return legacy(network, addr)
				}
			} else {
				dial = (&net.Dialer{Timeout: idle}).DialContext
			}
		}
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := fileTransferDial(ctx, idle, func(ctx context.Context) (net.Conn, error) {
				conn, err := dial(ctx, network, addr)
				if err != nil {
					err = fmt.Errorf("%w: %w", errFileTransferDial, err)
				}
				return conn, err
			})
			if err != nil {
				return nil, fileTransferTimeout(err, idle)
			}
			var timing *uploadTiming
			if uploading {
				timing = c.uploadTiming
			}
			// Socket deadlines use the real socket's clock, independently of an
			// injected observation/pacing clock (unit tests may freeze that).
			wrapped := &fileTransferConn{Conn: conn, idle: idle, clock: RealClock{}, reading: &reading, writing: &writing, awaiting: &awaiting, timing: timing, route: route}
			progressConn.Store(wrapped)
			return wrapped, nil
		}
		// TLS normally runs over the wrapped TCP connection. An injected TLS
		// dialer owns its handshake and authority checks; retain that path too.
		dialTLS := transport.DialTLSContext
		if dialTLS == nil && transport.DialTLS != nil {
			legacy := transport.DialTLS
			dialTLS = func(_ context.Context, network, addr string) (net.Conn, error) {
				return legacy(network, addr)
			}
		}
		if dialTLS != nil {
			// Let net/http handle custom ALPN using its standard HTTP/2 path.
			transport.ForceAttemptHTTP2 = true
			transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := fileTransferDial(ctx, idle, func(ctx context.Context) (net.Conn, error) {
					conn, err := dialTLS(ctx, network, addr)
					if err == nil {
						if tc, ok := conn.(*tls.Conn); ok {
							err = tc.HandshakeContext(ctx)
						}
						if err != nil {
							conn.Close()
						}
					}
					return conn, err
				})
				if err != nil {
					return nil, err
				}
				// An opaque custom TLS hook owns its I/O deadlines. Keep the
				// actual tls.Conn visible to net/http's protocol negotiation.
				return conn, nil
			}
		} else {
			// Ordinary/default and installed pinned TLS run over our raw
			// progress connection; keep their deadlines isolated from HTTP/2.
			transport.ForceAttemptHTTP2 = false
			if transport.TLSClientConfig == nil {
				transport.TLSClientConfig = &tls.Config{}
			} else {
				transport.TLSClientConfig = transport.TLSClientConfig.Clone()
			}
			transport.TLSClientConfig.NextProtos = []string{"http/1.1"}
			transport.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
		}
		transport.TLSHandshakeTimeout = 0
		transport.ResponseHeaderTimeout = 0
		// Each request owns its size budget and connection; no idle pools to retain.
		transport.DisableKeepAlives = true
		local.Transport = transport
	}
	res, err := c.doQueueRequest(&local, req, method == http.MethodGet || method == http.MethodHead)
	now := c.clock().Now()
	if res != nil {
		// Only an answered request is evidence of the server's latency. A
		// response before the body ended, or one held open by verification
		// reads, measures something else: keep its other evidence only.
		// Publication steps are the final PATCH's ordinary service (#2171).
		var latency, sending time.Duration
		var sent int64
		if headersAt, requestAt := wroteHeaders.Load(), wroteRequest.Load(); requestAt != 0 && verificationReads == publicationSteps {
			latency = max(time.Nanosecond, now.Sub(time.Unix(0, requestAt)))
			if headersAt != 0 {
				sending = time.Duration(requestAt - headersAt)
			}
		}
		if conn := progressConn.Load(); conn != nil {
			sent = conn.sent.Load()
		}
		c.uploadTiming.completed(route, latency, sent, sending, retryAfter(res.Header.Get("Retry-After"), now), res.StatusCode >= 200 && res.StatusCode < 300, now)
	} else if errors.Is(err, errFileTransferStalled) && (wroteHeaders.Load() != 0 || awaiting.Load()) {
		c.uploadTiming.abandoned(route)
	}
	if err != nil {
		return nil, fmt.Errorf("file transfer connection failed: %w", err)
	}
	reading.Store(true)
	return res, nil
}

func fileResponse(res *http.Response, want int, now ...time.Time) error {
	defer res.Body.Close()
	if res.StatusCode != want {
		return fileTransferError(res, "file transfer failed", now...)
	}
	_, err := io.Copy(io.Discard, res.Body)
	return err
}
func (c Client) HasFile(ctx context.Context, ref FileRef) error {
	return c.hasFile(ctx, ref, "")
}

func (c Client) hasFile(ctx context.Context, ref FileRef, purpose string) (headErr error) {
	done := stagingMeasure(ctx, stageBlobHead)
	defer func() { done(headErr) }()
	if err := ref.validate(); err != nil {
		return err
	}
	var headers map[string]string
	if purpose != "" {
		headers = map[string]string{"X-Myce-Upload-Purpose": purpose}
	}
	res, err := c.fileRequest(ctx, "HEAD", "/api/files/blobs/"+ref.SHA256, nil, headers, ref.SizeBytes)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fileTransferError(res, "file unavailable", c.clock().Now())
	}
	if res.ContentLength != ref.SizeBytes || res.Header.Get("ETag") != `"`+ref.SHA256+`"` {
		return errors.New("stored file identity mismatch")
	}
	c.publication.confirm(ref)
	return nil
}

const fileUploadChunkSize = 4 << 20 // Existing tus transfer chunk, also the creation-with-upload unit.

func (c Client) UploadFile(ctx context.Context, path string, ref FileRef) error {
	return c.uploadFile(ctx, path, ref, "")
}

// UploadJobInput opts newly created uploads into abandoned-input retention.
// Generic UploadFile imports (including file put and models) remain unmarked.
func (c Client) UploadJobInput(ctx context.Context, path string, ref FileRef) error {
	return c.uploadFile(ctx, path, ref, jobInputUploadPurpose)
}

// JobInputUploadProgress distinguishes local reads for PATCH from the latest
// durable offset acknowledged by the store. A nil offset means none was observed.
type JobInputUploadProgress struct {
	ReadThrough     int64
	ConfirmedOffset *int64
}

type jobInputUploadProgressKey struct{}

// WithJobInputUploadProgress reports each transfer attempt synchronously when
// it returns, after the HTTP transport has stopped reading the upload body.
func WithJobInputUploadProgress(ctx context.Context, report func(JobInputUploadProgress)) context.Context {
	return context.WithValue(ctx, jobInputUploadProgressKey{}, report)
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

func (c Client) uploadFileReader(ctx context.Context, f io.ReadSeeker, ref FileRef, purpose string) error {
	c.uploadTiming = &uploadTiming{}
	if c.publication != nil {
		// Every file in one result sees the same contended queue. Keep its
		// measured service/pressure instead of relearning from zero per file.
		c.uploadTiming = &c.publication.timing
	}
	var backoff retryBackoff
	for {
		if err := c.ownerError(ctx); err != nil {
			return err
		}
		started := c.clock().Now()
		err := c.uploadFileAttempt(ctx, f, ref, purpose)
		if err == nil || c.singleAttempt || !retryTransient(err) {
			return err
		}
		// Accepted chunks are progress, not the cost of the request that failed.
		since := started
		if progress := c.uploadTiming.lastRetryProgress(); progress.After(since) {
			since = progress
			backoff.progress()
		}
		now := c.clock().Now()
		if stopped := c.pause(ctx, backoff.next(err, now.Sub(since), c.Jitter)); stopped != nil {
			return &clientRetryStopped{err, stopped}
		}
	}
}

func (c Client) uploadFileAttempt(ctx context.Context, f io.ReadSeeker, ref FileRef, purpose string) error {
	return c.sendFileAttempt(ctx, f, ref, purpose, false)
}

func (c Client) sendFileAttempt(ctx context.Context, f io.ReadSeeker, ref FileRef, purpose string, small bool) error {
	var options jobfiles.UploadOption
	if report, ok := ctx.Value(jobInputUploadProgressKey{}).(func(JobInputUploadProgress)); ok && report != nil {
		options.Progress = func(progress jobfiles.UploadProgress) { report(JobInputUploadProgress(progress)) }
	}
	if s, ok := ctx.Value(fileStoreSubmissionKey{}).(Spec); ok && ctx.Value(fileStoreAttemptKey{}) == nil {
		var claim FileInputClaim
		err := c.Call(ctx, "POST", "/api/files/input-claims", map[string]any{"project": s.Project, "class": s.Class, "file": ref}, &claim)
		if err != nil {
			return err
		}
		ctx = context.WithValue(ctx, fileInputClaimKey{}, claim.ID)
	}
	if purpose == "" {
		options.ProbePurpose = fileImportUploadPurpose
	}
	options.Stream = purpose == jobInputUploadPurpose && ctx.Value(fileStoreAttemptKey{}) == nil
	if options.Stream && c.uploadTiming != nil {
		options.BodyProgress = func() { c.uploadTiming.noteBodyRead(c.clock().Now()) }
	}
	options.Retryable = retryTransient
	transfer := jobFilesTransfer(c)
	transfer.CreateWithBody = small
	err := transfer.Send(ctx, f, jobfiles.Ref(ref), purpose, options)
	switch {
	case err == nil:
		c.publication.confirm(ref)
	case errors.Is(err, jobfiles.ErrUploadMissing):
		return &uploadPendingError{err}
	}
	return err
}

// Scoped to upload reconciliation: missing sessions elsewhere remain permanent.
type uploadPendingError struct{ error }

func (e *uploadPendingError) Unwrap() error { return e.error }

func (c Client) DownloadFile(ctx context.Context, ref FileRef, dest string) (stageErr error) {
	return c.downloadFile(ctx, ref, dest, "/api/files/blobs/"+ref.SHA256)
}

func (c Client) downloadFile(ctx context.Context, ref FileRef, dest, endpoint string) (stageErr error) {
	traceSharedFile(ctx, ref)
	defer func() { stageErr = tracedSharedError(ctx, stageErr) }()
	return jobFilesTransfer(c, ctx).Download(ctx, jobfiles.Ref(ref), dest, endpoint)
}

type fileDownloadWriter struct{ io.Writer }

func (w fileDownloadWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		err = fmt.Errorf("%w: %w", errFileTransferLocal, err)
	}
	return n, err
}

func fileTransferError(res *http.Response, message string, observed ...time.Time) error {
	now := (RealClock{}).Now()
	if len(observed) > 0 {
		now = observed[0]
	}
	delay := retryAfter(res.Header.Get("Retry-After"), now)
	switch res.Header.Get("X-Myce-Error-Code") {
	case scopedCoordinatorRequiredCode:
		return scopedCoordinatorRequired()
	case "file_blob_unavailable":
		d := safeStagingCause(&StagingCause{Operation: res.Header.Get("X-Myce-Storage-Operation"), Error: res.Header.Get("X-Myce-Storage-Error"), Status: res.StatusCode})
		if d != nil {
			return &stagingError{*d, &HTTPError{Status: res.StatusCode, Code: "file_blob_unavailable", Message: "queue blob read failed", RetryAfter: delay}}
		}
	}
	var body struct {
		Cause *RuntimeCause `json:"cause"`
		Code  string        `json:"code"`
		Error string        `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&body) == nil {
		if fileStoreRefusalCode(body.Code) {
			return &HTTPError{Status: res.StatusCode, Code: body.Code, Message: body.Error, RetryAfter: delay, Cause: safeRuntimeCause(body.Cause)}
		}
		if publicErrorCode(body.Code) || body.Code == "request_failed" {
			return &HTTPError{Status: res.StatusCode, Code: body.Code, Message: message, RetryAfter: delay}
		}
	}

	if res.StatusCode == 410 && res.Header.Get("X-Myce-Error-Code") == "result_expired" {
		return resultExpired()
	}
	// HEAD has no response body; upload errors retain their typed code here.
	if code := res.Header.Get("X-Myce-Error-Code"); publicErrorCode(code) || code == "request_failed" {
		return &HTTPError{Status: res.StatusCode, Code: code, Message: message, RetryAfter: delay}
	}
	return &HTTPError{Status: res.StatusCode, Message: message, RetryAfter: delay}
}
