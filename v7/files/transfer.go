package files

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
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
	"time"

	"mycelium/v7/contract"
)

// Timing evidence for one transfer, after RFC 6298 and Karn's algorithm, as
// the Python client does: a request that makes no progress for its window is
// abandoned; the window is four times the slowest answered request, at least
// TCP's one-second minimum retransmission period, and doubles with each
// abandonment until a request is answered, up to TCP's 60-second maximum.
// There is no deadline on a transfer that keeps moving.
const (
	recoveryPeriod = time.Second
	maxRetransmit  = 60 * time.Second

	// Upload decisions can wait for durable storage without moving bytes.
	// Give them the control client's initial four-period response window.
	uploadDecisionWindow = 4 * recoveryPeriod
)

type transfer struct {
	base      string
	token     string
	hc        *http.Client
	writePart func(*os.File, []byte) (int, error)
	syncPart  func(*os.File) error
	handsBack bool
	say       func(string) // tells a waiting person; nil for a worker
	slowed    func(string) // the same, when myce quiet slows the upload
	gentle    bool         // a submission, which myce quiet slows

	moved       meter
	peers       sync.Map // pin → *http.Client trusting only that certificate
	unreachable sync.Map // peer URL → when a connection to it last failed
}

// source is one place a download reads from: the queue, or a peer that
// holds the bytes.
type source struct {
	base string
	hc   *http.Client
	peer *contract.FileHolder
	// quiet: this peer would rather not send now.
	quiet bool
}

type storeWaitKey struct{}

// WithFileStoreWait reports when a download is waiting for the queue's
// backing store. The transfer still follows its normal retry schedule.
func WithFileStoreWait(ctx context.Context, notify func()) context.Context {
	return context.WithValue(ctx, storeWaitKey{}, notify)
}

type checkpointRefusalKey struct{}

// WithCheckpointRefusal observes storage refusals even while Put is retrying.
// A nil refusal means the running publisher made it through publication.
func WithCheckpointRefusal(ctx context.Context, notify func(*contract.APIError)) context.Context {
	return context.WithValue(ctx, checkpointRefusalKey{}, notify)
}

func checkpointRefusal(ctx context.Context, api *contract.APIError) {
	if notify, ok := ctx.Value(checkpointRefusalKey{}).(func(*contract.APIError)); ok {
		notify(api)
	}
}

func noteCheckpointRefusal(ctx context.Context, err error) {
	var api *contract.APIError
	if errors.As(err, &api) {
		switch api.Code {
		case contract.CodeFileStoreCapacity, contract.CodeFileStoreUnavailable, contract.CodeFileStaysHome:
			checkpointRefusal(ctx, api)
		}
	}
}

type uploadProgressKey struct{}

// WithUploadProgress observes offsets reached while hashing and sending
// upload bodies. Retried reads can report the same offsets again.
func WithUploadProgress(ctx context.Context, progress func(file string, offset int64)) context.Context {
	return context.WithValue(ctx, uploadProgressKey{}, progress)
}

func uploadProgress(ctx context.Context, r io.Reader, file string, offset int64) io.Reader {
	progress, ok := ctx.Value(uploadProgressKey{}).(func(string, int64))
	if !ok {
		return r
	}
	return &countedUpload{r: r, offset: offset, report: func(offset int64) { progress(file, offset) }}
}

type countedUpload struct {
	r      io.Reader
	offset int64
	report func(int64)
}

func (r *countedUpload) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.offset += int64(n)
		r.report(r.offset)
	}
	return n, err
}

func (t *transfer) queue() source { return source{base: t.base, hc: t.hc} }

// NewTransfer returns the client- and worker-side transfer over a queue's
// file routes, authenticating with token. hc nil uses http.DefaultClient.
func NewTransfer(base, token string, hc *http.Client) contract.Transfer {
	return newTransfer(base, token, hc)
}

func newTransfer(base, token string, hc *http.Client) *transfer {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &transfer{
		base: strings.TrimRight(base, "/"), token: token, hc: hc,
		writePart: (*os.File).Write, syncPart: (*os.File).Sync,
	}
}

// pace is one Put or Get's evidence: answered service time, abandonments,
// and consecutive failures with no progress between them.
type pace struct {
	service           time.Duration
	abandoned         int
	failures          int
	decisionAbandoned int
}

func retransmitWindow(initial time.Duration, abandoned int) time.Duration {
	window := initial
	for i := 0; i < abandoned && window < maxRetransmit; i++ {
		window *= 2
	}
	return max(initial, min(window, maxRetransmit))
}

// wait pauses before retrying a failure that made no progress: Retry-After
// when the queue sent one, else one recovery period doubling per failure.
func (p *pace) wait(ctx context.Context, err error) error {
	p.failures++
	d := recoveryPeriod << min(p.failures-1, 6)
	var api *contract.APIError
	if errors.As(err, &api) && api.RetryAfter > 0 {
		d = api.RetryAfter
	}
	select {
	case <-time.After(min(d, maxRetransmit)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// errStalled: the transfer fell short of the required progress.
var errStalled = errors.New("file transfer made no progress")

// errPending: neither the session nor the blob exists; start the upload again.
var errPending = errors.New("upload session is missing and the file is not stored")

func retryable(err error) bool {
	var api *contract.APIError
	if errors.As(err, &api) {
		switch api.Status {
		case http.StatusConflict:
			return api.Code == "file_upload_offset_mismatch"
		case 408, 423, 429, 500, 502, 503, 504, http.StatusInsufficientStorage:
			return true
		}
		return false
	}
	return !errors.Is(err, ErrIntegrity) && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, contract.ErrIdentity)
}

// watchProgress includes the wait for headers. Callers renew the window
// when the transfer meets their progress requirement.
func watchProgress(ctx context.Context, window time.Duration) (context.Context, func(), func()) {
	ctx, cancel, timer := progressTimer(ctx, window)
	tick := func() { timer.Reset(window) }
	stop := func() {
		timer.Stop()
		cancel(nil)
	}
	return ctx, tick, stop
}

func progressTimer(ctx context.Context, window time.Duration) (context.Context, context.CancelCauseFunc, *time.Timer) {
	ctx, cancel := context.WithCancelCause(ctx)
	return ctx, cancel, time.AfterFunc(window, func() { cancel(errStalled) })
}

// do runs one request under a progress watchdog. GETs time the wait for
// headers and each read. Uploads renew their timer when either body moves.
func (t *transfer) do(ctx context.Context, p *pace, method, path string, body io.Reader, size int64, headers map[string]string) (*http.Response, func(), error) {
	return t.doAt(ctx, t.queue(), p, method, path, body, size, headers)
}

func (t *transfer) doAt(ctx context.Context, src source, p *pace, method, path string, body io.Reader, size int64, headers map[string]string) (*http.Response, func(), error) {
	decision := src.peer == nil && body == nil && (method == http.MethodPost && path == uploadsPath ||
		method == http.MethodHead && (strings.HasPrefix(path, blobsPath) || strings.HasPrefix(path, uploadsPath)))
	initial, abandoned := max(recoveryPeriod, 4*p.service), &p.abandoned
	if decision {
		initial, abandoned = uploadDecisionWindow, &p.decisionAbandoned
	}
	window := retransmitWindow(initial, *abandoned)
	ctx, cancel, timer := progressTimer(ctx, window)
	tick := func() { timer.Reset(window) }
	stop := func() {
		timer.Stop()
		cancel(nil)
	}
	if body != nil {
		if t.gentle {
			body = &quietReader{ctx: ctx, r: body, say: t.slowed}
		}
		body = &ticker{r: body, tick: tick}
	}
	req, err := http.NewRequestWithContext(ctx, method, src.base+path, body)
	if err != nil {
		stop()
		return nil, nil, err
	}
	if body != nil {
		req.ContentLength = size
	}
	if method == http.MethodPatch {
		// Once the body is on the wire, the store may be syncing and
		// publishing it. Keep the streaming watchdog until that point.
		trace := &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil && ctx.Err() == nil {
				timer.Reset(max(window, uploadDecisionWindow))
			}
		}}
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	}
	key := t.token
	if src.peer != nil {
		key = cmp.Or(src.peer.Key, t.token)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	if t.handsBack {
		req.Header.Set(handsBack, "1")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	started := time.Now()
	res, err := src.hc.Do(AwaitUpload(req))
	if err != nil {
		stop()
		if context.Cause(ctx) == errStalled {
			(*abandoned)++
			err = errStalled
		}
		return nil, nil, err
	}
	if !decision && body == nil {
		p.service = max(p.service, time.Since(started))
	}
	if method == http.MethodGet {
		if !timer.Stop() {
			cancel(errStalled)
			res.Body.Close()
			p.abandoned++
			return nil, nil, context.Cause(ctx)
		}
		res.Body = &timedReadCloser{ReadCloser: res.Body, ctx: ctx, cancel: cancel, timer: timer, window: window}
	} else {
		tick()
		res.Body = &tickReadCloser{ReadCloser: res.Body, tick: tick}
	}
	done := func() {
		res.Body.Close()
		stop()
	}
	return res, done, nil
}

// AwaitUpload holds a cooperative PATCH body until the store grants its
// offset. Go otherwise sends it on ExpectContinueTimeout, even on a proxy
// where reading from the client would itself grant premature permission.
func AwaitUpload(req *http.Request) *http.Request {
	if req.Method != http.MethodPatch || req.Body == nil || req.Header.Get(joinUpload) != "1" ||
		!strings.EqualFold(req.Header.Get("Expect"), "100-continue") || !strings.HasPrefix(req.URL.Path, uploadsPath) {
		return req
	}
	ready := make(chan struct{})
	grant := sync.OnceFunc(func() { close(ready) })
	// ReverseProxy forwards the interim response before this hook runs.
	trace := &httptrace.ClientTrace{Got1xxResponse: func(code int, _ textproto.MIMEHeader) error {
		if code == http.StatusContinue {
			grant()
		}
		return nil
	}}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	wait, cancel := context.WithCancel(req.Context())
	if req.RequestURI != "" {
		// net/http owns an incoming body and closes it after flushing the
		// response. A proxy's earlier Close would try to drain a small body
		// from a sender still waiting for admission or a final refusal.
		req.Body = io.NopCloser(req.Body)
	}
	req.Body = &joiningBody{req.Body, ready, wait, cancel}
	return req
}

type joiningBody struct {
	io.ReadCloser
	ready  <-chan struct{}
	wait   context.Context
	cancel context.CancelFunc
}

func (b *joiningBody) Read(p []byte) (int, error) {
	if b.ready != nil {
		select {
		case <-b.ready:
			b.ready = nil
		case <-b.wait.Done():
			return 0, b.wait.Err()
		}
	}
	return b.ReadCloser.Read(p)
}

func (b *joiningBody) Close() error {
	b.cancel()
	return b.ReadCloser.Close()
}

type ticker struct {
	r    io.Reader
	tick func()
}

func (t *ticker) Read(b []byte) (int, error) {
	n, err := t.r.Read(b)
	if n > 0 {
		t.tick()
	}
	return n, err
}

type tickReadCloser struct {
	io.ReadCloser
	tick func()
}

func (t *tickReadCloser) Read(b []byte) (int, error) {
	n, err := t.ReadCloser.Read(b)
	if n > 0 {
		t.tick()
	}
	return n, err
}

type timedReadCloser struct {
	io.ReadCloser
	ctx    context.Context
	cancel context.CancelCauseFunc
	timer  *time.Timer
	window time.Duration
}

func (r *timedReadCloser) Read(b []byte) (int, error) {
	if err := context.Cause(r.ctx); err != nil {
		return 0, err
	}
	// A download can do local disk work between reads.
	r.timer.Reset(r.window)
	n, err := r.ReadCloser.Read(b)
	if !r.timer.Stop() {
		r.cancel(errStalled)
		return n, context.Cause(r.ctx)
	}
	return n, err
}

// apiError reads an error reply into its typed form.
func apiError(res *http.Response) error {
	e := &contract.APIError{Status: res.StatusCode}
	var body struct {
		Code    string `json:"code"`
		Message string `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&body) == nil {
		e.Code, e.Message = body.Code, body.Message
	}
	if e.Code == "" {
		e.Code = "request_failed"
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		e.RetryAfter = time.Duration(s) * time.Second
	}
	if e.Code == contract.CodeFileDamaged {
		return errors.Join(ErrIntegrity, e)
	}
	return e
}

// ---- Put ------------------------------------------------------------------

// Upload is the foreground form of Put. It returns a capacity refusal for
// a new input so the caller can report the space the queue needs. A transfer
// that already holds a reservation waits for space to resume.
// say gets a line for the person waiting when the queue holds the upload up,
// and slowed gets one when myce quiet does.
func Upload(ctx context.Context, base, token string, hc *http.Client, f *os.File, say, slowed func(string)) (contract.FileRef, error) {
	t := newTransfer(base, token, hc)
	t.gentle, t.say, t.slowed = true, say, slowed
	return t.put(ctx, f, false)
}

// Put uploads the open file f, from offset 0, unless the queue already
// stores its bytes, resuming from the queue's accepted offset after any
// cut, and returns the identity the queue verified. It reads f only through
// ReadAt, never by its name.
func (t *transfer) Put(ctx context.Context, f *os.File) (contract.FileRef, error) {
	return t.put(ctx, f, true)
}

func (t *transfer) put(ctx context.Context, f *os.File, waitForCapacity bool) (contract.FileRef, error) {
	source := contextReader{ctx, io.NewSectionReader(f, 0, math.MaxInt64)}
	ref, err := hashContent(uploadProgress(ctx, source, "hash:"+f.Name(), 0))
	if err == nil {
		err = t.putRef(ctx, f, ref, waitForCapacity)
	}
	return ref, err
}

func (t *transfer) putRef(ctx context.Context, f *os.File, ref contract.FileRef, waitForCapacity bool) error {
	p := &pace{}
	var accepted int64
	for {
		offset, err := t.send(ctx, p, f, ref)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		noteCheckpointRefusal(ctx, err)
		if !retryable(err) {
			return err
		}
		var api *contract.APIError
		// A new input refusal belongs to the submitter. A PATCH has an
		// existing reservation, so keep trying from the verified offset.
		if !waitForCapacity && offset < 0 && errors.As(err, &api) && api.Status == http.StatusInsufficientStorage {
			return err
		}
		if offset > accepted {
			accepted, p.failures, p.abandoned = offset, 0, 0 // progress: retry at once
			p.decisionAbandoned = 0
			continue
		}
		if p.failures == 1 && t.say != nil {
			if q := currentQuiet(); q != (Quiet{}) && t.slowed != nil {
				sayQuiet(t.slowed, q) // perhaps another process is sending these bytes
			} else {
				t.say("myce: the queue hasn't answered about an upload yet, still trying")
			}
		}
		if err := p.wait(ctx, err); err != nil {
			return err
		}
	}
}

// send runs one upload attempt and returns the offset the queue had
// accepted when it began sending.
func (t *transfer) send(ctx context.Context, p *pace, f *os.File, ref contract.FileRef) (int64, error) {
	if ok, err := t.stored(ctx, p, ref); err != nil {
		return -1, err
	} else if ok {
		return ref.SizeBytes, nil
	}
	meta := "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256))
	headers := map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Length": strconv.FormatInt(ref.SizeBytes, 10), "Upload-Metadata": meta, joinUpload: "1",
	}
	if owner, ok := ctx.Value(resultOwner{}).(resultOwner); ok {
		claim, _ := json.Marshal(owner)
		headers[resultUpload] = string(claim)
	} else if t.gentle {
		headers[inputUploadHeader] = "1"
	}
	res, done, err := t.do(ctx, p, http.MethodPost, uploadsPath, nil, 0, headers)
	if err != nil {
		return -1, err
	}
	if res.StatusCode != http.StatusCreated {
		err := apiError(res)
		done()
		return -1, err
	}
	placed := res.Header.Get(verifiedHead) == ref.SHA256
	compress := res.Header.Get(acceptHeader) == encodingZstd
	join := res.Header.Get(joinUpload) == "1"
	done()
	if placed {
		return ref.SizeBytes, nil
	}
	tus := map[string]string{"Tus-Resumable": tusVersion}
	// Older queues omit progress on creation. PATCH still checks the offset
	// under the session lock if another sender advances it in the meantime.
	if res.Header.Get("Upload-Offset") == "" || res.Header.Get("Upload-Length") == "" {
		res, done, err = t.do(ctx, p, http.MethodHead, uploadsPath+ref.SHA256, nil, 0, tus)
		if err != nil {
			return -1, err
		}
		if res.StatusCode == http.StatusNotFound {
			done()
			return t.sessionGone(ctx, p, ref, -1)
		}
		if res.StatusCode != http.StatusOK {
			err := apiError(res)
			done()
			return -1, err
		}
		done()
	}
	offset, err1 := strconv.ParseInt(res.Header.Get("Upload-Offset"), 10, 64)
	length, err2 := strconv.ParseInt(res.Header.Get("Upload-Length"), 10, 64)
	if err1 != nil || err2 != nil || length != ref.SizeBytes || offset < 0 || offset > length {
		return -1, fmt.Errorf("invalid upload offset or length: %w", ErrIntegrity)
	}
	if claim := headers[resultUpload]; claim != "" {
		tus[resultUpload] = claim
	} else if headers[inputUploadHeader] == "1" {
		tus[inputUploadHeader] = "1"
	}
	tus["Upload-Offset"] = strconv.FormatInt(offset, 10)
	tus["Content-Type"] = tusContent
	if join {
		// Let a concurrent writer finish before sending the same bytes.
		tus[joinUpload] = "1"
		if offset < length {
			tus["Expect"] = "100-continue"
		}
	}
	body, size := uploadProgress(ctx, io.NewSectionReader(f, offset, length-offset), "send:"+ref.SHA256, offset), length-offset
	if compress && size > 0 {
		if body, err = newCompressed(body); err != nil {
			return offset, err
		}
		size, tus[encodingHeader] = -1, encodingZstd
	}
	res, done, err = t.do(ctx, p, http.MethodPatch, uploadsPath+ref.SHA256, body, size, tus)
	if err != nil {
		return offset, err
	}
	if res.StatusCode != http.StatusNoContent && res.StatusCode != http.StatusNotFound {
		defer done()
		return offset, apiError(res)
	}
	// Release the PATCH connection before checking the winning blob.
	placed = res.StatusCode == http.StatusNoContent && res.Header.Get(verifiedHead) == ref.SHA256
	done()
	if placed {
		return ref.SizeBytes, nil
	}
	return t.sessionGone(ctx, p, ref, offset)
}

// sessionGone settles an upload whose session ended under this sender:
// sessions are keyed by digest, so a concurrent sender of the same bytes
// finishes and removes the session this one was appending to. The bytes are
// then stored; otherwise the upload starts again.
func (t *transfer) sessionGone(ctx context.Context, p *pace, ref contract.FileRef, offset int64) (int64, error) {
	if ok, err := t.stored(ctx, p, ref); err != nil {
		return offset, err
	} else if ok {
		return ref.SizeBytes, nil
	}
	return offset, errPending
}

type localUploadKey struct{}

// stored asks whether the queue holds the exact bytes.
func (t *transfer) stored(ctx context.Context, p *pace, ref contract.FileRef) (bool, error) {
	var headers map[string]string
	if ctx.Value(localUploadKey{}) == true {
		headers = map[string]string{localBlobHeader: "1"}
	}
	res, done, err := t.do(ctx, p, http.MethodHead, blobsPath+ref.SHA256, nil, 0, headers)
	if err != nil {
		return false, err
	}
	defer done()
	switch res.StatusCode {
	case http.StatusOK:
		if res.ContentLength != ref.SizeBytes || res.Header.Get("ETag") != `"`+ref.SHA256+`"` {
			return false, ErrIntegrity
		}
		return true, nil
	case http.StatusNotFound, http.StatusGone:
		return false, nil
	}
	return false, apiError(res)
}

// ---- Get ------------------------------------------------------------------

// Get downloads ref to dest, from the nearest machine that holds it or
// else the queue, resuming a partial download with Range from whichever
// source comes next, and verifying size and SHA-256 before dest appears.
func (t *transfer) Get(ctx context.Context, ref contract.FileRef, dest string) error {
	return t.get(ctx, blobsPath+ref.SHA256, ref, dest, true, nil, false)
}

// sources is one download's view of who holds its bytes.
type sources struct {
	looked   bool
	holders  []contract.FileHolder
	excluded map[string]bool   // peer URLs this download stopped using, until it looks again
	corrupt  map[string]bool   // peer URLs whose bytes were wrong
	failed   bool              // the queue did not serve it
	used     map[string]string // URL → machine whose bytes are still in the partial file
}

// cache is where to look for parts of the file, and keep adds the file to it.
func (t *transfer) get(ctx context.Context, endpoint string, ref contract.FileRef, dest string, peers bool, cache *chunkIndex, keep bool) error {
	if !validRef(ref) {
		return ErrIntegrity
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	// Only retries within this call share a prefix. A sibling output can
	// have any ordinary name, including the name of an old partial file.
	partial, err := os.CreateTemp(filepath.Dir(dest), ".myce-download-*")
	if err != nil {
		return fail("input_staging", "io_error", "", err)
	}
	part := partial.Name()
	defer os.Remove(part)
	if err := partial.Close(); err != nil {
		return fail("input_staging", "io_error", "", err)
	}
	p := &pace{}
	restarted, reuse := false, cache
	land := landingOf(ctx)
	before := land.at()
	var cut *cutter
	if keep {
		cut = newCutter()
		defer func() {
			if cut != nil {
				close(cut.in)
			}
		}()
	}
	from := sources{excluded: map[string]bool{}, corrupt: map[string]bool{}, used: map[string]string{}}
	for {
		src := t.queue()
		if peers {
			src = t.nearest(ctx, ref, &from)
		}
		f, err := os.OpenFile(part, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return fail("input_staging", "io_error", "", err)
		}
		got, err := t.fetch(ctx, p, src, endpoint, ref, f, from.used, reuse, cut)
		_, local := CauseOf(err)
		// Sync even a prefix we intend to resume after a transport error.
		// Reopening the file can lose evidence of a writeback failure.
		var syncErr error
		if !local && (err == nil || got) {
			syncErr = t.syncPart(f)
		}
		if fileErr := errors.Join(syncErr, f.Close()); fileErr != nil && !local {
			err = fail("input_staging", "io_error", "", fileErr)
			local = true
		}
		if err == nil {
			err = verifyPart(part, ref)
			if err == nil {
				if keep {
					cache.add(ref.SHA256, cut.finish(ref.SizeBytes))
					cut = nil
				}
				if ref.Executable {
					if err := os.Chmod(part, 0o700); err != nil {
						return fail("input_staging", "io_error", "", err)
					}
				}
				return os.Rename(part, dest)
			}
			local = true
		}
		if local && errors.Is(err, ErrIntegrity) {
			// A disconnected peer is excluded from further reads, but its
			// prefix still needs a recheck if the completed file is corrupt.
			var suspects contract.FileSuspects
			for url, machine := range from.used {
				suspects.Machines = append(suspects.Machines, machine)
				from.corrupt[url] = true
			}
			t.suspect(ctx, ref, suspects)
		}
		if local {
			// A later Sync can succeed on the failed inode while a digest
			// still reads the expected bytes from the page cache.
			if removeErr := os.Remove(part); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				return fail("input_staging", "io_error", "", errors.Join(err, removeErr))
			}
			if restarted || ctx.Err() != nil {
				return err
			}
			land.to(before)
			restarted, reuse = true, nil // the second try reads every byte
			if keep {
				close(cut.in)
				cut = newCutter()
			}
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if src.peer != nil {
			// Another holder or the queue has the same bytes: go on from
			// the same offset at once.
			from.excluded[src.peer.URL] = true
			continue
		}
		if !retryable(err) {
			return err
		}
		if notify, ok := ctx.Value(storeWaitKey{}).(func()); ok {
			var api *contract.APIError
			if errors.As(err, &api) && api.Code == contract.CodeFileStoreUnavailable {
				notify()
			}
		}
		from.failed = true
		if got {
			p.failures, p.abandoned = 0, 0
			continue
		}
		if err := p.wait(ctx, err); err != nil {
			return err
		}
		// Another machine may hold it by now, or be back.
		from.looked = false
	}
}

// suspect tells the queue which holders a failed download read from. The
// download goes on without them whether or not the queue hears.
func (t *transfer) suspect(ctx context.Context, ref contract.FileRef, suspects contract.FileSuspects) {
	body, err := json.Marshal(suspects)
	if err != nil || len(suspects.Machines) == 0 {
		return
	}
	res, done, err := t.do(ctx, &pace{}, http.MethodPost, holdersPath+ref.SHA256, bytes.NewReader(body), int64(len(body)),
		map[string]string{"Content-Type": "application/json"})
	if err == nil {
		io.Copy(io.Discard, res.Body)
		done()
	}
}

// nearest is the holder that first confirms the exact bytes, or the queue.
// Every remaining holder is asked at once; the first answer wins, so the
// closest and least busy machine serves. One whose network is to stay quiet
// serves only what nobody else has.
func (t *transfer) nearest(ctx context.Context, ref contract.FileRef, from *sources) source {
	if !from.looked {
		from.looked, from.holders = true, t.holders(ctx, ref)
		clear(from.excluded)
	}
	var asked []contract.FileHolder
	for _, h := range from.holders {
		if !t.down(h.URL) && !from.excluded[h.URL] && !from.corrupt[h.URL] {
			asked = append(asked, h)
		}
	}
	if len(asked) == 0 {
		return t.queue()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan source, len(asked))
	for _, h := range asked {
		go func() {
			src := source{base: h.URL, hc: t.pinned(h.Pin), peer: &h}
			var ok bool
			if ok, src.quiet = t.confirms(ctx, src, ref); ok {
				answers <- src
			} else {
				answers <- source{}
			}
		}()
	}
	var quiet source
	for range asked {
		if src := <-answers; src.peer != nil && !src.quiet {
			return src
		} else if src.peer != nil {
			quiet = src
		}
	}
	if quiet.peer != nil {
		if ok, err := t.stored(ctx, &pace{}, ref); from.failed || err != nil || !ok {
			return quiet
		}
		return t.queue()
	}
	for _, h := range asked {
		from.excluded[h.URL] = true
	}
	return t.queue()
}

// down: a connection to url failed within the time the index takes to
// drop a machine that left (two periods), so it is not asked meanwhile.
func (t *transfer) down(url string) bool {
	at, ok := t.unreachable.Load(url)
	return ok && time.Since(at.(time.Time)) < 2*contract.IdlePeriod
}

// confirms asks one peer for the exact bytes, and whether its network is to
// stay quiet.
func (t *transfer) confirms(ctx context.Context, src source, ref contract.FileRef) (ok, quiet bool) {
	res, done, err := t.doAt(ctx, src, &pace{}, http.MethodHead, blobsPath+ref.SHA256, nil, 0, nil)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" || errors.Is(err, errStalled) || errors.Is(err, contract.ErrIdentity) {
			t.unreachable.Store(src.base, time.Now())
		}
		return false, false
	}
	defer done()
	return res.StatusCode == http.StatusOK && res.ContentLength == ref.SizeBytes && res.Header.Get("ETag") == `"`+ref.SHA256+`"`,
		res.Header.Get(quietHeader) != ""
}

// holders asks the queue who holds ref. A queue that cannot say leaves the
// queue as the only source.
func (t *transfer) holders(ctx context.Context, ref contract.FileRef) []contract.FileHolder {
	return t.lookupHolders(ctx, holdersPath+ref.SHA256)
}

func (t *transfer) lookupHolders(ctx context.Context, path string) []contract.FileHolder {
	res, done, err := t.do(ctx, &pace{}, http.MethodGet, path, nil, 0, nil)
	if err != nil {
		return nil
	}
	defer done()
	var out contract.FileHolders
	if res.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(res.Body, jsonLimit)).Decode(&out) != nil {
		return nil
	}
	return out.Holders
}

func (t *transfer) pinned(pin string) *http.Client {
	if hc, ok := t.peers.Load(pin); ok {
		return hc.(*http.Client)
	}
	hc, _ := t.peers.LoadOrStore(pin, &http.Client{Transport: contract.PinnedTransport(pin)})
	return hc.(*http.Client)
}

// fetch appends the rest of the blob to f and reports whether it got any
// further. Chunks the cache holds are copied from it, and one request brings
// everything a listed window lacks, so many small gaps cost one round trip.
// Without a cache or a chunk list the whole rest is one gap. File failures
// carry a cause so get can discard the partial.
func (t *transfer) fetch(ctx context.Context, p *pace, src source, endpoint string, ref contract.FileRef,
	f *os.File, used map[string]string, cache *chunkIndex, cut *cutter) (got bool, err error) {
	info, err := f.Stat()
	if err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	offset := info.Size()
	if offset > ref.SizeBytes {
		offset = 0
	}
	if offset == ref.SizeBytes {
		return false, nil
	}
	if offset == 0 {
		clear(used) // a fresh file
	}
	if src.peer != nil {
		p = &pace{} // a peer's pace is its own
	}
	if err := f.Truncate(offset); err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop() // ends the chunk list's request with this attempt
	list := t.chunkList(ctx, src, ref, cache, offset)
	out := downloadWriter{t, f, newDrain(f, offset), cut, landingOf(ctx)}
	var window []chunkAt // listed chunks from offset on
	for offset < ref.SizeBytes {
		if len(window) == 0 {
			window = <-list // nothing once the list has ended
		}
		gaps, end := []span(nil), offset
		for i, c := range window {
			if !cache.holds(c) {
				window[i].file = ""
				gaps = addGap(gaps, end, end+c.size)
			}
			end += c.size
		}
		if len(window) == 0 {
			gaps = addGap(gaps, offset, ref.SizeBytes)
		}
		if src.peer != nil {
			used[src.peer.URL] = src.peer.Machine // for its bytes or its list
		}
		n, left, err := t.fill(ctx, p, src, endpoint, ref, out, gaps, window, cache)
		got, offset, window = got || n > 0, offset+n, left
		if err != nil {
			return got, err
		}
	}
	return got, nil
}

// fill appends window to out, or the single gap of a file with no list. It
// returns how many bytes it wrote and, when a cached chunk turned out to be
// gone or damaged, the rest of the window with that chunk now missing.
func (t *transfer) fill(ctx context.Context, p *pace, src source, endpoint string, ref contract.FileRef,
	out io.Writer, gaps []span, window []chunkAt, cache *chunkIndex) (n int64, left []chunkAt, err error) {
	body := io.Reader(nil)
	if len(gaps) > 0 {
		var done func()
		if body, done, err = t.open(ctx, p, src, endpoint, ref, gaps); err != nil {
			return 0, nil, err
		}
		defer done()
	}
	take := func(size int64) error {
		m, err := io.CopyN(out, body, size)
		n += m
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return err
	}
	if len(window) == 0 {
		err = take(gaps[0].end - gaps[0].start) // before n is read: take advances it
		return n, nil, err
	}
	for i, c := range window {
		if c.file == "" {
			if err := take(c.size); err != nil {
				return n, nil, err
			}
			continue
		}
		held := cache.read(c)
		if held == nil {
			window[i].file = ""
			return n, window[i:], nil
		}
		m, err := out.Write(held)
		n += int64(m)
		if err != nil {
			return n, nil, err
		}
	}
	return n, nil, nil
}

// chunkList lists the file's chunks from offset on while the caller fetches,
// one window ahead. It ends early when src can't list them or the first
// window resembles nothing here.
func (t *transfer) chunkList(ctx context.Context, src source, ref contract.FileRef, cache *chunkIndex, offset int64) <-chan []chunkAt {
	list := make(chan []chunkAt)
	if cache == nil || ref.SizeBytes <= minChunk || !cache.ready() {
		close(list)
		return list
	}
	go func() {
		defer close(list)
		found := resembling{cache, map[[16]byte]chunkAt{}}
		for offset < ref.SizeBytes {
			window := t.chunkWindow(ctx, src, ref, offset)
			for _, c := range window {
				offset += c.size
			}
			if len(window) == 0 || offset > ref.SizeBytes {
				return
			}
			found.locate(window)
			if len(found.at) == 0 {
				return // unlike anything here: spare the source listing the rest
			}
			select {
			case list <- window:
			case <-ctx.Done():
				return
			}
		}
	}()
	return list
}

// chunkWindow asks src for the chunks that follow offset.
func (t *transfer) chunkWindow(ctx context.Context, src source, ref contract.FileRef, offset int64) (window []chunkAt) {
	res, done, err := t.doAt(ctx, src, &pace{}, http.MethodGet, blobsPath+ref.SHA256+"/chunks?from="+strconv.FormatInt(offset, 10), nil, 0, nil)
	if err != nil {
		return nil
	}
	defer done()
	if res.StatusCode != http.StatusOK {
		return nil
	}
	for {
		c, err := readChunk(res.Body)
		if err == io.EOF {
			return window
		} else if err != nil {
			return nil
		}
		window = append(window, chunkAt{chunk: c})
	}
}

// open requests the gaps of the blob, which arrive as one stream in order.
func (t *transfer) open(ctx context.Context, p *pace, src source, endpoint string, ref contract.FileRef, gaps []span) (io.Reader, func(), error) {
	headers, status := map[string]string{acceptHeader: encodingZstd}, http.StatusOK
	if gaps[0] != (span{0, ref.SizeBytes}) {
		headers["Range"], status = rangeHeader(gaps), http.StatusPartialContent
	}
	res, done, err := t.doAt(ctx, src, p, http.MethodGet, endpoint, nil, 0, headers)
	if err != nil {
		return nil, nil, err
	}
	if res.StatusCode >= 300 {
		defer done()
		return nil, nil, apiError(res)
	}
	if etag := res.Header.Get("ETag"); res.StatusCode != status || etag != "" && etag != `"`+ref.SHA256+`"` {
		done()
		return nil, nil, ErrIntegrity
	}
	wire := &t.moved.queue
	if src.peer != nil {
		wire = &t.moved.peer
	}
	body, closeBody, err := original(countReader{res.Body, wire}, res.Header)
	if err != nil {
		done()
		return nil, nil, err
	}
	return body, func() { closeBody(); done() }, nil
}

// Mark destination failures at the write boundary. io.Copy also returns
// response read errors, for which the written prefix is still usable.
type downloadWriter struct {
	t *transfer
	f *os.File
	d *drain
	c *cutter
	l *landing
}

func (w downloadWriter) Write(b []byte) (int, error) {
	n, err := w.t.writePart(w.f, b)
	if err == nil {
		err = w.d.advance(n)
	}
	if err != nil {
		return n, fail("input_staging", "io_error", "", err)
	}
	if w.c != nil {
		w.c.add(b)
	}
	w.l.add(n)
	return n, nil
}

func verifyPart(path string, ref contract.FileRef) error {
	got, err := hashFile(path)
	if err != nil {
		return err
	}
	if !got.SameBytes(ref) {
		return ErrIntegrity
	}
	return nil
}

// sha256Hex is the digest of data.
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
