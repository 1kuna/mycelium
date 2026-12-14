package files

import (
	"bytes"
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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"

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
)

type transfer struct {
	base      string
	token     string
	hc        *http.Client
	writePart func(*os.File, []byte) (int, error)
	syncPart  func(*os.File) error

	moved       meter
	chunks      *chunkIndex // the worker's file cache, set by Share; nil fetches whole files
	peers       sync.Map    // pin → *http.Client trusting only that certificate
	unreachable sync.Map    // peer URL → when a connection to it last failed
}

// source is one place a download reads from: the queue, or a peer that
// holds the bytes.
type source struct {
	base string
	hc   *http.Client
	peer *contract.FileHolder
}

func (t *transfer) queue() source { return source{base: t.base, hc: t.hc} }

// NewTransfer returns the client- and worker-side transfer over a queue's
// file routes, authenticating with token. hc nil uses http.DefaultClient.
func NewTransfer(base, token string, hc *http.Client) contract.Transfer {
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
	service   time.Duration
	abandoned int
	failures  int
}

func (p *pace) window() time.Duration {
	w := max(recoveryPeriod, 4*p.service)
	b := w
	for i := 0; i < p.abandoned && b < maxRetransmit; i++ {
		b *= 2
	}
	return max(w, min(b, maxRetransmit))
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
		case 408, 409, 423, 429, 500, 502, 503, 504, http.StatusInsufficientStorage:
			return true
		}
		return false
	}
	return !errors.Is(err, ErrIntegrity) && !errors.Is(err, os.ErrNotExist)
}

// watchProgress includes the wait for headers. Callers renew the window
// when the transfer meets their progress requirement.
func watchProgress(ctx context.Context, window time.Duration) (context.Context, func(), func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(window, func() { cancel(errStalled) })
	tick := func() { timer.Reset(window) }
	stop := func() {
		timer.Stop()
		cancel(nil)
	}
	return ctx, tick, stop
}

// do runs one request under a progress watchdog. The watchdog cancels the
// request when neither body moves for the window; tick, called on every
// body read, restarts it.
func (t *transfer) do(ctx context.Context, p *pace, method, path string, body io.Reader, size int64, headers map[string]string) (*http.Response, func(), error) {
	return t.doAt(ctx, t.queue(), p, method, path, body, size, headers)
}

func (t *transfer) doAt(ctx context.Context, src source, p *pace, method, path string, body io.Reader, size int64, headers map[string]string) (*http.Response, func(), error) {
	ctx, tick, stop := watchProgress(ctx, p.window())
	if body != nil {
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
	req.Header.Set("Authorization", "Bearer "+t.token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	started := time.Now()
	res, err := src.hc.Do(req)
	if err != nil {
		stop()
		if context.Cause(ctx) == errStalled {
			p.abandoned++
			err = errStalled
		}
		return nil, nil, err
	}
	if body == nil {
		p.service = max(p.service, time.Since(started))
	}
	p.abandoned = 0
	tick()
	res.Body = &tickReadCloser{ReadCloser: res.Body, tick: tick}
	done := func() {
		res.Body.Close()
		stop()
	}
	return res, done, nil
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
	return e
}

// ---- Put ------------------------------------------------------------------

// Put uploads the open file f, from offset 0, unless the queue already
// stores its bytes, resuming from the queue's accepted offset after any
// cut, and returns the identity the queue verified. It reads f only through
// ReadAt, never by its name.
func (t *transfer) Put(ctx context.Context, f *os.File) (contract.FileRef, error) {
	ref, rec, err := identify(f)
	if err != nil {
		return ref, err
	}
	p := &pace{}
	accepted := int64(-1)
	for {
		offset, err := t.send(ctx, p, f, ref)
		if err == nil {
			t.giveRecipe(ctx, ref, rec)
			return ref, nil
		}
		if ctx.Err() != nil {
			return ref, ctx.Err()
		}
		if !retryable(err) {
			return ref, err
		}
		if offset > accepted {
			accepted, p.failures = offset, 0 // progress: retry at once
			continue
		}
		if err := p.wait(ctx, err); err != nil {
			return ref, err
		}
	}
}

// send runs one upload attempt and returns the offset the queue had
// accepted when it began sending.
func (t *transfer) send(ctx context.Context, p *pace, f *os.File, ref contract.FileRef) (int64, error) {
	if ok, err := t.stored(ctx, p, ref); err != nil || ok {
		return ref.SizeBytes, err
	}
	meta := "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256))
	tus := map[string]string{"Tus-Resumable": tusVersion}
	res, done, err := t.do(ctx, p, http.MethodPost, uploadsPath, nil, 0, map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Length": strconv.FormatInt(ref.SizeBytes, 10), "Upload-Metadata": meta,
	})
	if err != nil {
		return -1, err
	}
	if res.StatusCode != http.StatusCreated {
		err := apiError(res)
		done()
		return -1, err
	}
	placed := res.Header.Get(verifiedHead) == ref.SHA256
	reads := res.Header.Get(acceptHeader) == encodingZstd
	done()
	if placed {
		return ref.SizeBytes, nil
	}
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
	offset, err1 := strconv.ParseInt(res.Header.Get("Upload-Offset"), 10, 64)
	length, err2 := strconv.ParseInt(res.Header.Get("Upload-Length"), 10, 64)
	done()
	if err1 != nil || err2 != nil || length != ref.SizeBytes || offset < 0 || offset > length {
		return -1, fmt.Errorf("invalid upload offset")
	}
	body, size := io.Reader(io.NewSectionReader(f, offset, ref.SizeBytes-offset)), ref.SizeBytes-offset
	patch := map[string]string{"Tus-Resumable": tusVersion, "Upload-Offset": strconv.FormatInt(offset, 10), "Content-Type": tusContent}
	if reads && compressible(sampleAt(f, offset, ref.SizeBytes)) {
		body, size = t.compress(body, ref.SizeBytes-offset), -1
		patch[encodingHeader] = encodingZstd
	}
	res, done, err = t.do(ctx, p, http.MethodPatch, uploadsPath+ref.SHA256, body, size, patch)
	if err != nil {
		return offset, err
	}
	defer done()
	if res.StatusCode == http.StatusNotFound {
		return t.sessionGone(ctx, p, ref, offset)
	}
	if res.StatusCode != http.StatusNoContent {
		return offset, apiError(res)
	}
	if res.Header.Get(verifiedHead) == ref.SHA256 {
		return ref.SizeBytes, nil
	}
	return t.sessionGone(ctx, p, ref, offset)
}

// sessionGone settles an upload whose session ended under this sender:
// sessions are keyed by digest, so a concurrent sender of the same bytes
// finishes and removes the session this one was appending to. The bytes are
// then stored; otherwise the upload starts again.
func (t *transfer) sessionGone(ctx context.Context, p *pace, ref contract.FileRef, offset int64) (int64, error) {
	if ok, err := t.stored(ctx, p, ref); err != nil || ok {
		return ref.SizeBytes, err
	}
	return offset, errPending
}

// stored asks whether the queue holds the exact bytes.
func (t *transfer) stored(ctx context.Context, p *pace, ref contract.FileRef) (bool, error) {
	res, done, err := t.do(ctx, p, http.MethodHead, blobsPath+ref.SHA256, nil, 0, nil)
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
	return t.get(ctx, blobsPath+ref.SHA256, ref, dest, true)
}

// sources is one download's view of who holds its bytes.
type sources struct {
	looked   bool
	holders  []contract.FileHolder
	excluded map[string]bool // peer URLs this download stopped using
	used     map[string]bool // peer URLs that wrote part of the file

	recipe recipe // the file's chunks, when the cache already holds some
	asked  bool   // the recipe was asked for
	whole  bool   // chunk reuse failed the digest: fetch every byte
}

func (t *transfer) get(ctx context.Context, endpoint string, ref contract.FileRef, dest string, peers bool) error {
	if !validRef(ref) {
		return ErrIntegrity
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	part := dest + ".myce-part"
	p := &pace{}
	restarted := false
	from := sources{excluded: map[string]bool{}, used: map[string]bool{}}
	for {
		src := t.queue()
		if peers {
			src = t.nearest(ctx, ref, &from)
		}
		f, err := os.OpenFile(part, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return fail("input_staging", "io_error", "", err)
		}
		var got bool
		if rec := t.reusable(ctx, src, endpoint, ref, &from); rec != nil {
			got, err = t.fetchChunks(ctx, p, src, endpoint, ref, f, rec)
		} else {
			got, err = t.fetch(ctx, p, src, endpoint, ref, f)
		}
		if got && src.peer != nil {
			from.used[src.peer.URL] = true
		}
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
			var rec recipe
			rec, err = t.verify(part, ref)
			if err == nil {
				if err := os.Rename(part, dest); err != nil {
					return err
				}
				if rec != nil {
					_ = t.chunks.save(ref.SHA256, rec) // a later download only reuses less
				}
				return nil
			}
			local, from.whole = true, true
			// Bytes that fail the digest never come from these peers again.
			for url := range from.used {
				from.excluded[url] = true
			}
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
			restarted = true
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
		if got {
			p.failures = 0
			continue
		}
		if err := p.wait(ctx, err); err != nil {
			return err
		}
	}
}

// nearest is the holder that first confirms the exact bytes, or the queue.
// Every remaining holder is asked at once; the first answer wins, so the
// closest and least busy machine serves.
func (t *transfer) nearest(ctx context.Context, ref contract.FileRef, from *sources) source {
	if !from.looked {
		from.looked, from.holders = true, t.holders(ctx, ref)
	}
	var asked []contract.FileHolder
	for _, h := range from.holders {
		if !t.down(h.URL) && !from.excluded[h.URL] {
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
			if t.confirms(ctx, src, ref) {
				answers <- src
			} else {
				answers <- source{}
			}
		}()
	}
	for range asked {
		if src := <-answers; src.peer != nil {
			return src
		}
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

// confirms asks one peer for the exact bytes.
func (t *transfer) confirms(ctx context.Context, src source, ref contract.FileRef) bool {
	res, done, err := t.doAt(ctx, src, &pace{}, http.MethodHead, blobsPath+ref.SHA256, nil, 0, nil)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" || errors.Is(err, errStalled) || errors.Is(err, contract.ErrIdentity) {
			t.unreachable.Store(src.base, time.Now())
		}
		return false
	}
	defer done()
	return res.StatusCode == http.StatusOK && res.ContentLength == ref.SizeBytes && res.Header.Get("ETag") == `"`+ref.SHA256+`"`
}

// holders asks the queue who holds ref. A queue that cannot say leaves the
// queue as the only source.
func (t *transfer) holders(ctx context.Context, ref contract.FileRef) []contract.FileHolder {
	res, done, err := t.do(ctx, &pace{}, http.MethodGet, holdersPath+ref.SHA256, nil, 0, nil)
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

// fetch appends the rest of the blob to f and reports whether any byte
// arrived. File failures carry a cause so get can discard the partial.
func (t *transfer) fetch(ctx context.Context, p *pace, src source, endpoint string, ref contract.FileRef, f *os.File) (bool, error) {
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
	headers := map[string]string{acceptHeader: encodingZstd}
	if offset > 0 {
		headers["Range"] = "bytes=" + strconv.FormatInt(offset, 10) + "-"
	}
	if src.peer != nil {
		p = &pace{} // a peer's pace is its own
	}
	res, done, err := t.doAt(ctx, src, p, http.MethodGet, endpoint, nil, 0, headers)
	if err != nil {
		return false, err
	}
	defer done()
	switch {
	case res.StatusCode == http.StatusPartialContent && offset > 0:
	case res.StatusCode == http.StatusOK:
		offset = 0
	default:
		return false, apiError(res)
	}
	if etag := res.Header.Get("ETag"); etag != "" && etag != `"`+ref.SHA256+`"` {
		return false, ErrIntegrity
	}
	if err := f.Truncate(offset); err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	n, err := t.receive(src, res, downloadWriter{t, f}, ref.SizeBytes-offset)
	return n > 0, err
}

// compress streams r through zstd, counting what it keeps off the wire.
func (t *transfer) compress(r io.Reader, original int64) io.Reader {
	pr, pw := io.Pipe()
	go func() {
		var wire atomic.Int64
		enc, err := zstd.NewWriter(countWriter{pw, &wire}, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
		if err == nil {
			var n int64
			n, err = io.Copy(enc, r)
			if cerr := enc.Close(); err == nil {
				err = cerr
			}
			if err == nil {
				t.moved.saved.Add(max(n-wire.Load(), 0))
			}
		}
		pw.CloseWithError(err)
	}()
	return pr
}

// receive copies up to limit original bytes of a reply to w, counting the
// bytes that crossed the wire by source and what compression kept off it.
func (t *transfer) receive(src source, res *http.Response, w io.Writer, limit int64) (int64, error) {
	var wire atomic.Int64
	body, closeBody, err := decoded(res, &wire)
	if err != nil {
		return 0, err
	}
	defer closeBody()
	// Read to the end, so an encoded frame's trailer is checked and counted.
	n, err := io.Copy(w, &bounded{r: body, left: limit})
	if src.peer != nil {
		t.moved.peer.Add(wire.Load())
	} else {
		t.moved.queue.Add(wire.Load())
	}
	t.moved.saved.Add(max(n-wire.Load(), 0))
	return n, err
}

// Mark destination failures at the write boundary. io.Copy also returns
// response read errors, for which the written prefix is still usable.
type downloadWriter struct {
	t *transfer
	f *os.File
}

func (w downloadWriter) Write(b []byte) (int, error) {
	n, err := w.t.writePart(w.f, b)
	if err != nil {
		return n, fail("input_staging", "io_error", "", err)
	}
	return n, nil
}

func verifyPart(path string, ref contract.FileRef) error {
	got, err := hashFile(path)
	if err != nil {
		return err
	}
	if got != ref {
		return ErrIntegrity
	}
	return nil
}

// verify checks the downloaded file and, for a transfer with a chunk cache,
// cuts it into its recipe in the same read.
func (t *transfer) verify(path string, ref contract.FileRef) (recipe, error) {
	if t.chunks == nil || !chunked(ref.SizeBytes) {
		return nil, verifyPart(path, ref)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rec recipe
	h := sha256.New()
	c := newChunker(func(ch chunk) error { rec = append(rec, ch); return nil })
	n, err := io.Copy(io.MultiWriter(h, c), f)
	if err == nil {
		err = c.Close()
	}
	if err != nil {
		return nil, err
	}
	if n != ref.SizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return nil, ErrIntegrity
	}
	return rec, nil
}

// identify hashes f and, when it is large enough to share chunks, cuts it
// in the same read.
func identify(f io.ReaderAt) (contract.FileRef, recipe, error) {
	h := sha256.New()
	var rec recipe
	c := newChunker(func(ch chunk) error { rec = append(rec, ch); return nil })
	n, err := io.Copy(io.MultiWriter(h, c), io.NewSectionReader(f, 0, math.MaxInt64))
	if err == nil {
		err = c.Close()
	}
	if err != nil {
		return contract.FileRef{}, nil, err
	}
	if !chunked(n) {
		rec = nil
	}
	return contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: n}, rec, nil
}

// giveRecipe hands the queue the recipe of bytes it now stores, so it never
// reads a blob to cut one. A queue that refuses it only serves no recipe.
func (t *transfer) giveRecipe(ctx context.Context, ref contract.FileRef, rec recipe) {
	if rec == nil {
		return
	}
	raw := make([]byte, 0, len(rec)*recipeRecord)
	for _, ch := range rec {
		raw = ch.append(raw)
	}
	res, done, err := t.do(ctx, &pace{}, http.MethodPut, recipePath+ref.SHA256, bytes.NewReader(raw), int64(len(raw)), nil)
	if err == nil {
		done()
	}
	_ = res
}

// reusable is the file's recipe when the cache holds some of its chunks.
// It is asked for once per download, from the first source; any holder
// cuts the same bytes the same way.
func (t *transfer) reusable(ctx context.Context, src source, endpoint string, ref contract.FileRef, from *sources) recipe {
	if t.chunks == nil || from.whole || endpoint != blobsPath+ref.SHA256 || !chunked(ref.SizeBytes) {
		return nil
	}
	if !from.asked {
		from.asked = true
		if rec := t.askRecipe(ctx, src, ref); rec != nil && t.chunks.has(rec) {
			from.recipe = rec
		}
	}
	return from.recipe
}

func (t *transfer) askRecipe(ctx context.Context, src source, ref contract.FileRef) recipe {
	res, done, err := t.doAt(ctx, src, &pace{}, http.MethodGet, recipePath+ref.SHA256, nil, 0, nil)
	if err != nil {
		return nil
	}
	defer done()
	limit := (ref.SizeBytes/minChunk + 1) * recipeRecord
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if res.StatusCode != http.StatusOK || err != nil || int64(len(raw)) > limit {
		return nil
	}
	rec, ok := parseRecipe(raw, ref.SizeBytes)
	if !ok {
		return nil
	}
	return rec
}

// fetchChunks writes the file from its first missing chunk on: chunks the
// cache holds are copied once they verify, and each run of missing chunks
// is one range request. The part file always ends on a chunk boundary, so
// a cut-off download resumes there from any source.
func (t *transfer) fetchChunks(ctx context.Context, p *pace, src source, endpoint string, ref contract.FileRef, f *os.File, rec recipe) (bool, error) {
	info, err := f.Stat()
	if err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	k, start := 0, int64(0)
	for k < len(rec) && start+int64(rec[k].size) <= info.Size() {
		start += int64(rec[k].size)
		k++
	}
	if err := f.Truncate(start); err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return false, fail("input_staging", "io_error", "", err)
	}
	if src.peer != nil {
		p = &pace{}
	}
	got := false
	w := downloadWriter{t, f}
	for k < len(rec) {
		if b, ok := t.chunks.read(rec[k]); ok {
			if _, err := w.Write(b); err != nil {
				return got, err
			}
			t.moved.reused.Add(int64(len(b)))
			got, start, k = true, start+int64(len(b)), k+1
			continue
		}
		end, j := start, k
		for j < len(rec) && (j == k || !t.chunks.held(rec[j])) {
			end += int64(rec[j].size)
			j++
		}
		n, err := t.fetchRange(ctx, p, src, endpoint, ref, w, start, end)
		got = got || n > 0
		if err != nil {
			return got, err
		}
		start, k = end, j
	}
	return got, nil
}

// fetchRange copies bytes [start, end) of the file to w.
func (t *transfer) fetchRange(ctx context.Context, p *pace, src source, endpoint string, ref contract.FileRef, w io.Writer, start, end int64) (int64, error) {
	res, done, err := t.doAt(ctx, src, p, http.MethodGet, endpoint, nil, 0, map[string]string{acceptHeader: encodingZstd,
		"Range": "bytes=" + strconv.FormatInt(start, 10) + "-" + strconv.FormatInt(end-1, 10)})
	if err != nil {
		return 0, err
	}
	defer done()
	if res.StatusCode != http.StatusPartialContent {
		return 0, apiError(res)
	}
	if etag := res.Header.Get("ETag"); etag != "" && etag != `"`+ref.SHA256+`"` {
		return 0, ErrIntegrity
	}
	n, err := t.receive(src, res, w, end-start)
	if err == nil && n != end-start {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

// sha256Hex is the digest of data.
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
