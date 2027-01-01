package files

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

// cutTransport breaks the first PATCH or GET after half its body and
// records every PATCH's offset and every Range asked.
type cutTransport struct {
	base    http.RoundTripper
	mu      sync.Mutex
	cut     bool
	after   int64 // body bytes on the wire before the cut
	offsets []int64
	ranges  []string
}

type cutBody struct {
	io.ReadCloser
	left int64
}

func (b *cutBody) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, errors.New("connection cut")
	}
	n, err := b.ReadCloser.Read(p[:min(int64(len(p)), b.left)])
	b.left -= int64(n)
	return n, err
}

func (c *cutTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.mu.Lock()
	if r.Method == http.MethodPatch {
		off, _ := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
		c.offsets = append(c.offsets, off)
		if !c.cut {
			c.cut = true
			r.Body = &cutBody{ReadCloser: r.Body, left: c.after}
		}
	}
	if v := r.Header.Get("Range"); v != "" {
		c.ranges = append(c.ranges, v)
	}
	c.mu.Unlock()
	res, err := c.base.RoundTrip(r)
	if err == nil && r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, blobsPath) && !strings.HasSuffix(r.URL.Path, "/chunks") && !c.cut {
		c.cut = true
		res.Body = &cutBody{ReadCloser: res.Body, left: c.after}
	}
	return res, err
}

func TestUploadBlobHeadWaitsForDecisionAndRecoversFromLostConnection(t *testing.T) {
	for _, tc := range []struct {
		name     string
		first    func(*http.Request) error
		requests int
		elapsed  time.Duration
	}{
		{"slow decision", func(r *http.Request) error {
			select {
			case <-time.After(2 * time.Second):
				return nil
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}, 1, 2 * time.Second},
		{"cut connection", func(*http.Request) error { return io.ErrUnexpectedEOF }, 2, time.Second},
		{"silent connection", func(r *http.Request) error {
			<-r.Context().Done()
			return r.Context().Err()
		}, 2, 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := []byte("already stored")
			ref := refOf(data)
			path := filepath.Join(t.TempDir(), "file")
			writeFile(t, path, data)
			synctest.Test(t, func(t *testing.T) {
				requests := 0
				hc := &http.Client{Transport: rivalTransport(func(r *http.Request) (*http.Response, error) {
					requests++
					if r.Method != http.MethodHead || r.URL.Path != blobsPath+ref.SHA256 {
						t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					}
					if requests == 1 {
						if err := tc.first(r); err != nil {
							return nil, err
						}
					}
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, ContentLength: ref.SizeBytes,
						Header: http.Header{"Etag": {strconv.Quote(ref.SHA256)}}}, nil
				})}
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				start := time.Now()
				got, err := putPath(ctx, NewTransfer("https://queue.example", "", hc), path)
				if got != ref || err != nil || requests != tc.requests || time.Since(start) != tc.elapsed {
					t.Fatalf("got %v, %v in %s with %d requests", got, err, time.Since(start), requests)
				}
			})
		})
	}
}

func TestSlowBlobMissDoesNotDelayStalledUploadRecovery(t *testing.T) {
	data := []byte("new file")
	ref := refOf(data)
	path := filepath.Join(t.TempDir(), "file")
	writeFile(t, path, data)
	synctest.Test(t, func(t *testing.T) {
		heads, patches := 0, 0
		hc := &http.Client{Transport: rivalTransport(func(r *http.Request) (*http.Response, error) {
			switch r.Method {
			case http.MethodHead:
				heads++
				if heads == 1 {
					time.Sleep(3 * time.Second)
				}
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
			case http.MethodPost:
				return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Header: http.Header{
					"Upload-Offset": {"0"}, "Upload-Length": {strconv.FormatInt(ref.SizeBytes, 10)},
				}}, nil
			case http.MethodPatch:
				patches++
				if patches == 1 {
					start := time.Now()
					<-r.Context().Done()
					if elapsed := time.Since(start); elapsed != time.Second {
						t.Errorf("silent PATCH canceled after %s, want 1s", elapsed)
					}
					return nil, r.Context().Err()
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					return nil, err
				}
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody,
					Header: http.Header{http.CanonicalHeaderKey(verifiedHead): {ref.SHA256}}}, nil
			}
			return nil, errors.New("unexpected method")
		})}
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		start := time.Now()
		got, err := putPath(ctx, NewTransfer("https://queue.example", "", hc), path)
		if got != ref || err != nil || heads != 2 || patches != 2 || time.Since(start) != 5*time.Second {
			t.Fatalf("got %v, %v in %s with %d HEADs and %d PATCHes", got, err, time.Since(start), heads, patches)
		}
	})
}

func TestUploadWaitsForEachStorageDecision(t *testing.T) {
	data := []byte("new file")
	ref := refOf(data)
	path := filepath.Join(t.TempDir(), "file")
	writeFile(t, path, data)
	synctest.Test(t, func(t *testing.T) {
		var requested []string
		hc := &http.Client{Transport: rivalTransport(func(r *http.Request) (*http.Response, error) {
			requested = append(requested, r.Method+" "+r.URL.Path)
			res := &http.Response{Body: http.NoBody, Header: make(http.Header)}
			switch {
			case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, blobsPath):
				res.StatusCode = http.StatusNotFound
			case r.Method == http.MethodPost:
				res.StatusCode = http.StatusCreated // older queues omit the offset
			case r.Method == http.MethodHead:
				res.StatusCode = http.StatusOK
				res.Header.Set("Upload-Offset", "0")
				res.Header.Set("Upload-Length", strconv.FormatInt(ref.SizeBytes, 10))
			case r.Method == http.MethodPatch:
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					return nil, err
				}
				httptrace.ContextClientTrace(r.Context()).WroteRequest(httptrace.WroteRequestInfo{})
				res.StatusCode = http.StatusNoContent
				res.Header.Set(verifiedHead, ref.SHA256)
			default:
				return nil, errors.New("unexpected method")
			}
			select {
			case <-time.After(3 * time.Second):
				return res, nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		})}
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		got, err := putPath(ctx, NewTransfer("https://queue.example", "", hc), path)
		want := []string{"HEAD " + blobsPath + ref.SHA256, "POST " + uploadsPath,
			"HEAD " + uploadsPath + ref.SHA256, "PATCH " + uploadsPath + ref.SHA256}
		if got != ref || err != nil || !slices.Equal(requested, want) {
			t.Fatalf("got %v, %v with requests %v", got, err, requested)
		}
	})
}

func TestSlowUploadCreationCanBackOffPastInitialDecisionWindow(t *testing.T) {
	data := []byte("output")
	ref := refOf(data)
	path := filepath.Join(t.TempDir(), "file")
	writeFile(t, path, data)
	synctest.Test(t, func(t *testing.T) {
		var heads, posts, patches int
		hc := &http.Client{Transport: rivalTransport(func(r *http.Request) (*http.Response, error) {
			res := &http.Response{Body: http.NoBody, Header: make(http.Header)}
			switch r.Method {
			case http.MethodHead:
				heads++
				res.StatusCode = http.StatusNotFound
			case http.MethodPost:
				posts++
				select {
				case <-time.After(5 * time.Second):
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
				res.StatusCode = http.StatusCreated
				res.Header.Set("Upload-Offset", "0")
				res.Header.Set("Upload-Length", strconv.FormatInt(ref.SizeBytes, 10))
			case http.MethodPatch:
				patches++
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					return nil, err
				}
				res.StatusCode = http.StatusNoContent
				res.Header.Set(verifiedHead, ref.SHA256)
			default:
				return nil, errors.New("unexpected method")
			}
			return res, nil
		})}
		ctx, cancel := context.WithTimeout(t.Context(), 14*time.Second)
		defer cancel()
		got, err := putPath(ctx, NewTransfer("https://queue.example", "", hc), path)
		if got != ref || err != nil || heads != 2 || posts != 2 || patches != 1 {
			t.Fatalf("got %v, %v with %d HEADs, %d POSTs and %d PATCHes", got, err, heads, posts, patches)
		}
	})
}

func TestBatchReuseLeavesDoubtfulBlobForUploadToRepair(t *testing.T) {
	q := newQueueSide(t, OnReuseFiles(func(ctx context.Context, refs []contract.FileRef, present func(context.Context, contract.FileRef) (bool, error)) ([]contract.FileRef, error) {
		var reused []contract.FileRef
		for _, ref := range refs {
			ok, err := present(ctx, ref)
			if err != nil {
				return nil, err
			}
			if ok {
				reused = append(reused, ref)
			}
		}
		return reused, nil
	}))
	data := []byte("original")
	doubtful := q.storeBytes(t, data)
	sound := q.storeBytes(t, []byte("another blob"))
	writeFile(t, q.store.blobPath(doubtful.SHA256), []byte("badbytes"))
	q.store.damaged.Store(doubtful.SHA256, damage{of: blobFile(doubtful)})
	var refusal *contract.APIError
	if present, err := q.store.Stat(t.Context(), doubtful); present || !errors.As(err, &refusal) || refusal.Code != contract.CodeFileStoreBusy {
		t.Fatalf("Stat of doubtful copy returned %t, %v, want retryable file_store_busy", present, err)
	}
	head := httptest.NewRequest(http.MethodHead, blobsPath+doubtful.SHA256, nil)
	headResult := httptest.NewRecorder()
	q.store.Handler().ServeHTTP(headResult, head)
	if headResult.Code != http.StatusNotFound {
		t.Fatalf("HEAD of doubtful copy returned %d", headResult.Code)
	}
	refs, err := json.Marshal([]contract.FileRef{doubtful, sound})
	if err != nil {
		t.Fatal(err)
	}
	batch := httptest.NewRequest(http.MethodPost, "/api/files/reuse", bytes.NewReader(refs))
	reply := httptest.NewRecorder()
	q.store.Handler().ServeHTTP(reply, batch)
	var reused []contract.FileRef
	if err := json.Unmarshal(reply.Body.Bytes(), &reused); err != nil || reply.Code != http.StatusOK ||
		!slices.Equal(reused, []contract.FileRef{sound}) {
		t.Fatalf("batch returned %d, %v, %v", reply.Code, reused, err)
	}
	path := filepath.Join(t.TempDir(), "correct")
	writeFile(t, path, data)
	if got, err := putPath(t.Context(), q.t, path); err != nil || got != doubtful {
		t.Fatalf("repair upload: %v, %v", got, err)
	}
	got, err := os.ReadFile(q.store.blobPath(doubtful.SHA256))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("stored after repair: %q, %v", got, err)
	}
	if present, err := q.store.Stat(t.Context(), doubtful); !present || err != nil {
		t.Fatalf("Stat of repaired copy returned %t, %v", present, err)
	}
}

func TestUploadCutAtHalfResumesFromServerOffset(t *testing.T) {
	q := newQueueSide(t)
	// The retry may land on an older queue that doesn't advertise joining.
	cut := &cutTransport{base: q.srv.Client().Transport, after: 3 * mib}
	var sessionHeads int
	transport := rivalTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodHead && strings.HasPrefix(req.URL.Path, uploadsPath) {
			sessionHeads++
			if !cut.cut {
				t.Error("extra offset lookup after creation")
			}
		}
		if req.Method == http.MethodPatch {
			wantJoin := !cut.cut
			if (req.Header.Get(joinUpload) == "1") != wantJoin || (req.Header.Get("Expect") == "100-continue") != wantJoin {
				t.Errorf("wrong negotiation at offset %s", req.Header.Get("Upload-Offset"))
			}
		}
		res, err := cut.RoundTrip(req)
		if err == nil && req.Method == http.MethodPost && cut.cut {
			res.Header.Del(joinUpload)
			res.Header.Del("Upload-Offset")
			res.Header.Del("Upload-Length")
		}
		return res, err
	})
	tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: transport})
	data := pattern(6 * mib)
	path := t.TempDir() + "/input.bin"
	writeFile(t, path, data)

	ref, err := putPath(context.Background(), tr, path)
	if err != nil {
		t.Fatal(err)
	}
	if ref != refOf(data) {
		t.Fatalf("ref %+v", ref)
	}
	if sessionHeads != 1 {
		t.Fatalf("older queue: got %d session lookups, want 1", sessionHeads)
	}
	if len(cut.offsets) != 2 || cut.offsets[0] != 0 || cut.offsets[1] <= 0 || cut.offsets[1] > int64(len(data)/2) {
		t.Fatalf("PATCH offsets %v: the retry must resume from the server's accepted offset", cut.offsets)
	}
	r, err := q.store.Open(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(r)
	r.Close()
	if !bytes.Equal(got, data) {
		t.Fatal("stored bytes differ")
	}
}

type rivalTransport func(*http.Request) (*http.Response, error)

func (r rivalTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return r(req)
}

// Two attempts that write byte-identical outputs upload them at once; the
// one whose session the other finished must find the stored blob, not fail
// the attempt with file_upload_not_found.
func TestUploadFinishedByAnotherSenderIsStored(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4096)
	ref := refOf(data)
	base := q.srv.Client().Transport.(*http.Transport).Clone()
	base.MaxConnsPerHost = 1
	// Force the HTTP transport's fallback before the final reply arrives.
	base.ExpectContinueTimeout = time.Nanosecond
	t.Cleanup(base.CloseIdleConnections)
	var resent atomic.Bool
	var heads int
	rival := rivalTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodHead && strings.HasPrefix(req.URL.Path, blobsPath) {
			heads++
		}
		if req.Method != http.MethodPatch {
			return base.RoundTrip(req)
		}
		// Finish after the offset check, before this PATCH reaches the queue.
		if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
			t.Errorf("rival create: %s", res.Status)
		}
		res := rawRequest(t, q, http.MethodPatch, uploadsPath+ref.SHA256, data, map[string]string{
			"Tus-Resumable": tusVersion, "Upload-Offset": "0", "Content-Type": tusContent,
		})
		if res.StatusCode != http.StatusNoContent {
			t.Errorf("rival patch: %s", res.Status)
		}
		req.Body = takeoverBody{req.Body, func() { resent.Store(true) }}
		return base.RoundTrip(req)
	})
	path := t.TempDir() + "/result.txt"
	writeFile(t, path, data)
	got, err := putPath(context.Background(), NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: rival}), path)
	if err != nil || got != ref {
		t.Fatalf("Put = %+v, %v", got, err)
	}
	if resent.Load() || heads != 2 {
		t.Fatalf("lost PATCH race: resent body = %v, blob checks = %d", resent.Load(), heads)
	}
}

type takeoverBody struct {
	io.ReadCloser
	takeover func()
}

func (b takeoverBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.takeover()
	}
	return n, err
}

func TestUploadTakeoverRetiresInterruptedConnection(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4096)
	ref := refOf(data)
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	// A competing sender cancels the writer just as the final bytes
	// arrive. Even a successful PATCH may have interrupted the socket.
	req := httptest.NewRequest(http.MethodPatch, uploadsPath+ref.SHA256, bytes.NewReader(data))
	req.Header.Set("Tus-Resumable", tusVersion)
	req.Header.Set("Upload-Offset", "0")
	req.Header.Set("Content-Type", tusContent)
	req.Body = takeoverBody{req.Body, func() {
		q.store.mu.Lock()
		defer q.store.mu.Unlock()
		q.store.writers[ref.SHA256].cancel()
	}}
	w := httptest.NewRecorder()
	q.store.Handler().ServeHTTP(w, req)
	if res := w.Result(); res.StatusCode != http.StatusNoContent || res.Header.Get("Connection") != "close" {
		t.Fatalf("interrupted PATCH: %s, Connection %q", res.Status, res.Header.Get("Connection"))
	}
	readBlob(t, q.store, ref, string(data))
}

type uploadRecorder struct {
	*httptest.ResponseRecorder
	body *io.PipeReader
}

func (w uploadRecorder) SetReadDeadline(time.Time) error { return w.body.Close() }

func TestJoiningUploadWaitsForProgressThenResumesStalledPrefix(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4096)
	ref := refOf(data)
	path := t.TempDir() + "/input.bin"
	writeFile(t, path, data)
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	synctest.Test(t, func(t *testing.T) {
		body, sender := io.Pipe()
		defer sender.Close()
		w := uploadRecorder{httptest.NewRecorder(), body}
		req := httptest.NewRequest(http.MethodPatch, uploadsPath+ref.SHA256, body)
		req.Header.Set("Tus-Resumable", tusVersion)
		req.Header.Set("Upload-Offset", "0")
		req.Header.Set("Content-Type", tusContent)
		req.Header.Set(joinUpload, "1")
		go q.store.Handler().ServeHTTP(w, req)
		synctest.Wait()
		// The transfer outlives the inactivity window. A second sender
		// must neither take it over nor strand it after the last byte.
		var offsets []string
		route := q.store.Handler()
		next := rivalTransport(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPatch {
				offsets = append(offsets, req.Header.Get("Upload-Offset"))
				// This in-process transport stands in for net/http.
				httptrace.ContextClientTrace(req.Context()).Got1xxResponse(http.StatusContinue, nil)
			}
			rec := httptest.NewRecorder()
			route.ServeHTTP(rec, req)
			return rec.Result(), nil
		})
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			got, err := putPath(t.Context(), NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: next}), path)
			if err != nil || got != ref {
				t.Errorf("joining sender = %+v, %v", got, err)
			}
		}()
		for i := 0; i < 2; i++ {
			time.Sleep(3 * maxRetransmit / 4)
			if _, err := sender.Write(data[i*100 : (i+1)*100]); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		<-finished
		if len(offsets) != 1 || offsets[0] != "200" {
			t.Fatalf("resume offsets %v", offsets)
		}
		synctest.Wait()
		if w.Code != http.StatusRequestTimeout {
			t.Fatalf("stalled sender: %d", w.Code)
		}
	})
}

func rawRequest(t *testing.T, q *queueSide, method, path string, body []byte, headers map[string]string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(method, q.srv.URL+path, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer secret-token")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := q.srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func create(t *testing.T, q *queueSide, ref contract.FileRef) *http.Response {
	return rawRequest(t, q, http.MethodPost, uploadsPath, nil, map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Length": strconv.FormatInt(ref.SizeBytes, 10),
		"Upload-Metadata": "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256)), inputUploadHeader: "1",
	})
}

func errorCode(t *testing.T, res *http.Response) string {
	t.Helper()
	var body struct{ Code string }
	json.NewDecoder(res.Body).Decode(&body)
	return body.Code
}

func TestCorruptedByteFailsVerificationAndLeavesNoBlob(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4096)
	ref := refOf(data)
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	bad := append([]byte(nil), data...)
	bad[2000] ^= 1
	res := rawRequest(t, q, http.MethodPatch, uploadsPath+ref.SHA256, bad, map[string]string{
		"Tus-Resumable": tusVersion, "Upload-Offset": "0", "Content-Type": tusContent,
	})
	if res.StatusCode != http.StatusBadRequest || errorCode(t, res) != "file_upload_integrity" {
		t.Fatalf("got %s", res.Status)
	}
	if ok, _ := q.store.Stat(context.Background(), ref); ok {
		t.Fatal("a corrupted upload became a blob")
	}
	if res := rawRequest(t, q, http.MethodHead, blobsPath+ref.SHA256, nil, nil); res.StatusCode != http.StatusNotFound {
		t.Fatalf("HEAD after corruption: %s", res.Status)
	}
	if res := rawRequest(t, q, http.MethodHead, uploadsPath+ref.SHA256, nil, map[string]string{"Tus-Resumable": tusVersion}); res.StatusCode != http.StatusNotFound {
		t.Fatalf("the corrupted session stayed: %s", res.Status)
	}
	if entries, _ := os.ReadDir(q.store.root + "/uploads"); len(entries) != 0 {
		t.Fatalf("upload bytes left behind: %v", entries)
	}
}

func TestBlobHeadExactLengthETagAndRangeResume(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(mib)
	ref := q.storeBytes(t, data)
	head := rawRequest(t, q, http.MethodHead, blobsPath+ref.SHA256, nil, nil)
	if head.StatusCode != 200 || head.ContentLength != ref.SizeBytes || head.Header.Get("ETag") != `"`+ref.SHA256+`"` {
		t.Fatalf("HEAD %s length %d etag %q", head.Status, head.ContentLength, head.Header.Get("ETag"))
	}
	part := rawRequest(t, q, http.MethodGet, blobsPath+ref.SHA256, nil, map[string]string{"Range": "bytes=1000-"})
	got, _ := io.ReadAll(part.Body)
	if part.StatusCode != http.StatusPartialContent || !bytes.Equal(got, data[1000:]) {
		t.Fatalf("Range: %s, %d bytes", part.Status, len(got))
	}
	for _, tc := range []struct {
		etag   string
		status int
		want   []byte
	}{
		{head.Header.Get("ETag"), http.StatusPartialContent, data[1000:]},
		{`"stale"`, http.StatusOK, data},
	} {
		res := rawRequest(t, q, http.MethodGet, blobsPath+ref.SHA256, nil, map[string]string{
			"Range": "bytes=1000-", "If-Range": tc.etag, acceptHeader: encodingZstd,
		})
		body, closeBody, err := original(res.Body, res.Header)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(body)
		closeBody()
		if err != nil || res.StatusCode != tc.status || !bytes.Equal(got, tc.want) {
			t.Errorf("If-Range %s: %s, %d bytes, %v", tc.etag, res.Status, len(got), err)
		}
	}

	// A download resumes its own temporary file after a cut.
	cut := &cutTransport{base: q.srv.Client().Transport, after: 400_000}
	tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: cut})
	dest := t.TempDir() + "/out/data.bin"
	if err := tr.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("resumed download differs")
	}
	if err := q.t.Get(t.Context(), ref, filepath.Join(t.TempDir(), strings.Repeat("x", 255))); err != nil {
		t.Errorf("the longest name there can be: %v", err)
	}
	// Whole 128 KiB blocks of the cut reply are kept.
	if want := []string{"bytes=393216-1048575"}; !slices.Equal(cut.ranges, want) {
		t.Fatalf("ranges %v", cut.ranges)
	}

	var api *contract.APIError
	if err := tr.Get(context.Background(), refOf([]byte("absent")), dest+"2"); !errors.As(err, &api) || api.Status != 404 {
		t.Fatalf("missing file: %v", err)
	}
}

func TestFullDownloadReplacesFailedPartialBeforePublishing(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4096)
	ref := q.storeBytes(t, data)
	for _, name := range []string{"sync", "write"} {
		t.Run(name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "blob")
			// Keep the failed inode alive. Its bytes can still look correct in
			// the page cache, and another sync on that inode can succeed.
			failed := dest + ".failed"
			injected := false
			inject := func(f *os.File) error {
				if err := os.Link(f.Name(), failed); err != nil {
					t.Fatal(err)
				}
				injected = true
				return syscall.EIO
			}
			tr := NewTransfer(q.srv.URL, "secret-token", q.srv.Client()).(*transfer)
			rewritten := 0
			tr.writePart = func(f *os.File, b []byte) (int, error) {
				if name == "write" && !injected {
					n, err := f.Write(b[:1])
					if err != nil {
						t.Fatal(err)
					}
					return n, inject(f)
				}
				n, err := f.Write(b)
				if injected {
					rewritten += n
				}
				return n, err
			}
			tr.syncPart = func(f *os.File) error {
				if _, err := os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("published before sync")
				}
				if !injected {
					return inject(f)
				}
				return f.Sync()
			}
			if err := tr.Get(t.Context(), ref, dest); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, data) || rewritten != len(data) {
				t.Fatalf("published %d bytes after rewriting %d: %v", len(got), rewritten, err)
			}
			old, err := os.Stat(failed)
			if err != nil {
				t.Fatal(err)
			}
			if published, err := os.Stat(dest); err != nil || os.SameFile(old, published) {
				t.Fatalf("expected a new file after local failure: %v", err)
			}
		})
	}
}

func TestInputDownloadReleasesStagingAfterPersistentLocalFailure(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4096)
	ref := q.storeBytes(t, data)
	for _, tc := range []struct {
		op          string
		err         error
		class, code string
	}{
		{"sync", syscall.EIO, "io_error", ""},
		{"sync", syscall.ENOSPC, "host", contract.CauseDiskHeadroom},
		{"write", syscall.EIO, "io_error", ""},
		{"write", syscall.ENOSPC, "host", contract.CauseDiskHeadroom},
	} {
		t.Run(tc.op+"/"+tc.class, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tr := NewTransfer(q.srv.URL, "secret-token", q.srv.Client()).(*transfer)
			attempts := 0
			attempt := func() {
				attempts++
				if attempts > 2 {
					cancel() // bound a regression in the transport retry loop
				}
			}
			switch tc.op {
			case "sync":
				tr.syncPart = func(*os.File) error {
					attempt()
					return tc.err
				}
			case "write":
				tr.writePart = func(f *os.File, b []byte) (int, error) {
					attempt()
					n, err := f.Write(b[:1]) // progress must not reset the retry bound
					if err != nil {
						t.Fatal(err)
					}
					return n, tc.err
				}
			}
			sweep := NewSweeper(0).(*sweeper)
			sweep.disk = func(string) (uint64, uint64, error) { return 50e9 + 12*mib, 1000 * gib, nil }
			s := NewStager(t.TempDir(), "", tr, sweep)
			work := t.TempDir()
			_, err := s.Stage(ctx, contract.Launch{Inputs: contract.FileManifest{"input": ref}}, work)
			cause, ok := CauseOf(err)
			if attempts != 2 || !errors.Is(err, tc.err) || !ok || cause.Class != tc.class || cause.Code != tc.code {
				t.Fatalf("after %d attempts: cause %+v, err %v", attempts, cause, err)
			}
			key := contract.FileKey(ref)
			for _, path := range []string{filepath.Join(s.root, key), filepath.Join(work, "input")} {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("published unsynced input %s: %v", path, err)
				}
			}
			lock := s.keyLock(key)
			if !lock.TryAcquire(1) {
				t.Fatal("download retained the cache lock")
			}
			lock.Release(1)
			if err := CheckHeadroom(t.Context(), sweep, s.root, 12*mib); err != nil {
				t.Fatalf("download retained its reservation: %v", err)
			}
		})
	}
}

func TestFullDownloadDiscardsLastFailedPartial(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4096)
	ref := q.storeBytes(t, data)
	dest := filepath.Join(t.TempDir(), "blob")
	attempts := 0
	q.t.(*transfer).syncPart = func(*os.File) error {
		attempts++
		if attempts > 2 {
			t.Fatal("repeated a persistent writeback failure")
		}
		return syscall.EIO
	}
	if err := q.t.Get(t.Context(), ref, dest); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Get: %v", err)
	}
	if entries, err := os.ReadDir(filepath.Dir(dest)); err != nil || len(entries) != 0 {
		t.Fatalf("failed download left files: %v, %v", entries, err)
	}
}

func TestInputAdmissionLeavesRoomForResults(t *testing.T) {
	const total = 512 * gib
	attempt := contract.AttemptRef{Job: "job", Attempt: 1}
	session := contract.WorkerSession{Machine: "worker", Session: "current"}
	q := newQueueSide(t, AllowResultUpload(func(ref contract.AttemptRef, owner contract.WorkerSession) bool {
		return ref == attempt && owner == session
	}))
	var free atomic.Uint64
	q.store.disk = func(string) (uint64, uint64, error) {
		return free.Load(), total, nil
	}
	input := []byte("first input")
	inputRef := refOf(input)
	free.Store(cleanLine(total) + uint64(len(input)))
	if res := create(t, q, inputRef); res.StatusCode != http.StatusCreated {
		t.Fatalf("initial input: %s", res.Status)
	}

	data := []byte("finished result")
	ref := refOf(data)
	free.Store(cleanLine(total))
	if res := create(t, q, ref); res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("input used space reserved for results: %s", res.Status)
	}
	manifest, _ := json.Marshal(contract.FileManifest{"new": ref})
	if res := rawRequest(t, q, http.MethodPost, "/api/files/preflight", manifest, nil); res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("input preflight: %s", res.Status)
	}

	createResult := func(owner contract.WorkerSession) *http.Response {
		claim, _ := json.Marshal(resultOwner{attempt, owner})
		return rawRequest(t, q, http.MethodPost, uploadsPath, nil, map[string]string{
			"Tus-Resumable": tusVersion, "Upload-Length": strconv.FormatInt(ref.SizeBytes, 10),
			"Upload-Metadata": "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256)),
			resultUpload:      string(claim),
		})
	}
	stale := session
	stale.Session = "old"
	if res := createResult(stale); res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("stale session created a result reservation: %s", res.Status)
	}
	floor := Floor(total)
	free.Store(floor + uint64(len(input)+len(data)-1))
	if res := createResult(session); res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("result ignored the earlier input reservation: %s", res.Status)
	}
	free.Add(1)
	if res := createResult(session); res.StatusCode != http.StatusCreated {
		t.Fatalf("result above the hard floor: %s", res.Status)
	}
	patch := func(ref contract.FileRef, offset string, body []byte, owner contract.WorkerSession) *http.Response {
		headers := map[string]string{"Tus-Resumable": tusVersion, "Content-Type": tusContent, "Upload-Offset": offset}
		if owner != (contract.WorkerSession{}) {
			claim, _ := json.Marshal(resultOwner{attempt, owner})
			headers[resultUpload] = string(claim)
		}
		return rawRequest(t, q, http.MethodPatch, uploadsPath+ref.SHA256, body, headers)
	}
	if res := patch(ref, "0", data[:4], session); res.StatusCode != http.StatusNoContent || res.Header.Get("Upload-Offset") != "4" {
		t.Fatalf("first result PATCH: %s, offset %q", res.Status, res.Header.Get("Upload-Offset"))
	}
	// Free space shrank after admission. Either outstanding upload fits
	// individually even though their combined reservations no longer fit.
	free.Store(floor + uint64(len(input)+len(data)-5))
	if res := createResult(stale); res.StatusCode != http.StatusCreated || res.Header.Get("Upload-Offset") != "4" {
		t.Fatalf("old session could not resume the reserved digest: %s, offset %q", res.Status, res.Header.Get("Upload-Offset"))
	}
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated || res.Header.Get("Upload-Offset") != "4" {
		t.Fatalf("same-digest input could not join: %s, offset %q", res.Status, res.Header.Get("Upload-Offset"))
	}
	if res := patch(ref, "4", data[4:6], stale); res.StatusCode != http.StatusNoContent {
		t.Fatalf("result sender could not resume the reserved digest: %s", res.Status)
	}
	if res := patch(inputRef, "0", input, contract.WorkerSession{}); res.StatusCode != http.StatusNoContent {
		t.Fatalf("input lost its earlier reservation: %s", res.Status)
	}
	free.Store(0)
	if res := patch(ref, "6", data[6:], session); res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("result wrote on an exhausted disk: %s", res.Status)
	}
	free.Store(floor + uint64(len(data)-6))
	path := filepath.Join(t.TempDir(), "result")
	writeFile(t, path, data)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	got, err := putPath(ForResult(ctx, attempt, session), q.t, path)
	if err != nil || got != ref {
		t.Fatalf("resumed result: %v, %v", got, err)
	}
	readBlob(t, q.store, got, string(data))
}

func TestPatchSavesAcceptedBytesWhenSpaceShrinks(t *testing.T) {
	q := newQueueSide(t)
	const total = 512 * gib
	floor := Floor(total)
	data := bytes.Repeat([]byte{'a'}, 2*mib)
	ref := refOf(data)
	var probes atomic.Int64
	q.store.disk = func(string) (uint64, uint64, error) {
		if probes.Add(1) <= 2 { // POST and the first chunk
			return floor + 2*mib, total, nil
		}
		return floor, total, nil
	}
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	r := httptest.NewRequest(http.MethodPatch, uploadsPath+ref.SHA256, bytes.NewReader(data))
	r.Header.Set("Tus-Resumable", tusVersion)
	r.Header.Set("Content-Type", tusContent)
	r.Header.Set("Upload-Offset", "0")
	w := httptest.NewRecorder()
	q.store.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusInsufficientStorage || q.store.Demand() != mib {
		t.Fatalf("pressure: HTTP %d, demand %d", w.Code, q.store.Demand())
	}
	res := rawRequest(t, q, http.MethodHead, r.URL.Path, nil, map[string]string{"Tus-Resumable": tusVersion})
	if got := res.Header.Get("Upload-Offset"); got != strconv.Itoa(mib) {
		t.Fatalf("accepted offset = %q, want %d", got, mib)
	}
}

func TestAdmittedInputWaitsForTheHardFloor(t *testing.T) {
	q := newQueueSide(t)
	var free atomic.Uint64
	const total = 512 * gib
	floor := Floor(total)
	free.Store(floor + mib)
	q.store.disk = func(string) (uint64, uint64, error) { return free.Load(), total, nil }
	data := []byte("input admitted before pressure")
	ref := refOf(data)
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	headers := map[string]string{"Tus-Resumable": tusVersion, "Content-Type": tusContent, "Upload-Offset": "0"}
	path := uploadsPath + ref.SHA256
	if res := rawRequest(t, q, http.MethodPatch, path, data[:5], headers); res.StatusCode != http.StatusNoContent {
		t.Fatal(res.Status)
	}
	free.Store(floor - 1)
	refused := make(chan struct{})
	var signal sync.Once
	hc := &http.Client{Transport: rivalTransport(func(r *http.Request) (*http.Response, error) {
		res, err := q.srv.Client().Transport.RoundTrip(r)
		if err == nil && r.Method == http.MethodPatch && res.StatusCode == http.StatusInsufficientStorage {
			signal.Do(func() { close(refused) })
		}
		return res, err
	})}
	file := filepath.Join(t.TempDir(), "input")
	writeFile(t, file, data)
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := Upload(ctx, q.srv.URL, "secret-token", hc, f, nil, nil)
		done <- err
	}()
	select {
	case <-refused:
	case err := <-done:
		t.Fatalf("upload returned before space recovered: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	res := rawRequest(t, q, http.MethodHead, path, nil, map[string]string{"Tus-Resumable": tusVersion})
	if got := res.Header.Get("Upload-Offset"); got != "5" {
		t.Fatalf("offset during pressure = %q, want 5", got)
	}
	free.Store(floor + mib)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	readBlob(t, q.store, ref, string(data))
}

func TestUploadAdmissionWithMixedVersions(t *testing.T) {
	const total = 512 * gib
	claim := ForResult(t.Context(), contract.AttemptRef{Job: "job", Attempt: 1},
		contract.WorkerSession{Machine: "worker", Session: "current"})
	for _, tc := range []struct {
		name string
		ctx  context.Context
		opts []StoreOption
	}{
		{"legacy sender", t.Context(), []StoreOption{AllowResultUpload(func(contract.AttemptRef, contract.WorkerSession) bool { return false })}},
		{"legacy receiver", claim, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newQueueSide(t, tc.opts...)
			q.store.disk = func(string) (uint64, uint64, error) { return cleanLine(total) - mib, total, nil }
			data := []byte("completed across versions")
			path := filepath.Join(t.TempDir(), "result")
			writeFile(t, path, data)
			ctx, cancel := context.WithTimeout(tc.ctx, 4*time.Second)
			defer cancel()
			ref, err := putPath(ctx, q.t, path)
			if err != nil || ref != refOf(data) {
				t.Fatalf("result upload: %v, %v", ref, err)
			}
			readBlob(t, q.store, ref, string(data))
		})
	}
}

func TestCapacityRefusesOnlyBelowTheFloor(t *testing.T) {
	var extra uint64
	q := newQueueSide(t)
	q.store.floor = 1000
	q.store.disk = func(string) (uint64, uint64, error) { return 1050 + extra, 1 << 40, nil }

	if res := create(t, q, refOf(pattern(100))); res.StatusCode != http.StatusInsufficientStorage || errorCode(t, res) != contract.CodeFileStoreCapacity {
		t.Fatalf("over the floor: %s", res.Status)
	}
	if res := create(t, q, refOf(pattern(40))); res.StatusCode != http.StatusCreated {
		t.Fatalf("within the room: %s", res.Status)
	}
	// The open 40-byte upload holds its room.
	if res := create(t, q, refOf(pattern(41))); res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("second upload counted the first's room: %s", res.Status)
	}
	small, _ := json.Marshal(contract.FileManifest{"a": refOf(pattern(5))})
	if res := rawRequest(t, q, http.MethodPost, "/api/files/preflight", small, nil); res.StatusCode != 200 {
		t.Fatalf("preflight within room: %s", res.Status)
	}
	shared := refOf(pattern(8))
	aliases, _ := json.Marshal(contract.FileManifest{"a": shared, "b": shared})
	if res := rawRequest(t, q, http.MethodPost, "/api/files/preflight", aliases, nil); res.StatusCode != http.StatusOK {
		t.Fatalf("preflight counted the same missing blob twice: %s", res.Status)
	}
	conflicting := shared
	conflicting.SizeBytes++
	invalid, _ := json.Marshal(contract.FileManifest{"a": shared, "b": conflicting})
	if res := rawRequest(t, q, http.MethodPost, "/api/files/preflight", invalid, nil); res.StatusCode != http.StatusBadRequest {
		t.Fatalf("preflight accepted conflicting sizes for one digest: %s", res.Status)
	}
	big, _ := json.Marshal(contract.FileManifest{"a": refOf(pattern(500))})
	if res := rawRequest(t, q, http.MethodPost, "/api/files/preflight", big, nil); res.StatusCode != http.StatusInsufficientStorage {
		t.Fatalf("preflight over the floor: %s", res.Status)
	}

	if got := q.store.Demand(); got != 540 {
		t.Fatalf("preflight wanted %d bytes above the floor, want 540 including the open upload", got)
	}
	select {
	case <-q.store.Pressure():
	default:
		t.Fatal("admission shortage did not wake the queue's sweep")
	}
	// A refused upload can be retried once the volume has enough room.
	extra = 500
	if res := create(t, q, refOf(pattern(100))); res.StatusCode != http.StatusCreated {
		t.Fatalf("after room became available: %s", res.Status)
	}
	if got := q.store.Demand(); got != 0 {
		t.Fatalf("satisfied storage demand remained at %d bytes", got)
	}
	claim := rawRequest(t, q, http.MethodPost, "/api/files/input-claims", []byte(`{"project":"p","class":"ci","file":{"sha256":"`+strings.Repeat("a", 64)+`","size_bytes":1}}`), nil)
	var body map[string]any
	json.NewDecoder(claim.Body).Decode(&body)
	if body["id"] != "claim-"+strings.Repeat("a", 64) {
		t.Fatalf("claim %v", body)
	}
	bad := rawRequest(t, q, http.MethodPost, "/api/files/input-claims", []byte(`{"project":"","file":{"sha256":"x","size_bytes":3}}`), nil)
	if json.NewDecoder(bad.Body).Decode(&body); bad.StatusCode != http.StatusBadRequest || body["code"] != "job_spec_invalid" {
		t.Fatalf("invalid claim: %s %v", bad.Status, body)
	}
}

func TestCompletedUploadCanRetryIndexCommit(t *testing.T) {
	// The callback can report a missing index file after the payload rename
	// succeeds. That error must not be mistaken for a missing upload.
	var failure error = &os.PathError{Op: "open", Path: "index", Err: os.ErrNotExist}
	store, err := OpenStore(t.TempDir(), 1, OnStored(func(contract.FileRef) error { return failure }))
	if err != nil {
		t.Fatal(err)
	}
	const body = "accepted after the index commit"
	ref := refOf([]byte(body))
	st, err := store.createUpload(ref, func() uploadKind { return uploadOrdinary })
	if err != nil {
		t.Fatal(err)
	}
	st, err = store.appendUpload(st, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.finishUpload(st); !errors.Is(err, failure) {
		t.Fatalf("finishing upload returned %v, want index error %v", err, failure)
	}
	assertHot(t, store, ref, true)
	if saved, err := store.readUpload(ref.SHA256); err != nil || saved.Offset != ref.SizeBytes {
		t.Fatalf("failed index commit lost the completed session: offset %d, error %v", saved.Offset, err)
	}
	failure = nil
	if err := store.finishUpload(st); err != nil {
		t.Fatal(err)
	}
	if _, err := store.readUpload(ref.SHA256); !missing(err) {
		t.Fatalf("completed session still exists: %v", err)
	}
}

func TestProjectWheelReuploadRepairsSameSizeCorruption(t *testing.T) {
	q := newQueueSide(t)
	contents := []byte("wheel archive")
	ref := refOf(contents)
	local := filepath.Join(t.TempDir(), "fixture.whl")
	writeFile(t, local, contents)
	f, err := os.Open(local)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	upload := func() {
		t.Helper()
		got, err := PutProjectWheel(t.Context(), q.srv.URL, "secret-token", q.srv.Client(), "project", f, nil)
		if err != nil || got != ref {
			t.Fatalf("upload = %+v, %v", got, err)
		}
	}
	upload()
	parts := strings.Split(projectWheelURL("project", ref.SHA256), "/")
	stored := q.store.projectWheelPath(parts[len(parts)-2], ref.SHA256)
	writeFile(t, stored, make([]byte, len(contents)))
	upload()
	if err := verifyPart(stored, ref); err != nil {
		t.Fatalf("reuploaded wheel is still corrupt: %v", err)
	}
	upload()
}

func TestDownloadPreservesAnExistingFileNamedLikeItsOldPartial(t *testing.T) {
	q := newQueueSide(t)
	ref := q.storeBytes(t, []byte("generated download"))
	dest := filepath.Join(t.TempDir(), "report")
	neighbor := dest + ".myce-part"
	want := []byte("another output")
	writeFile(t, neighbor, want)
	if err := q.t.Get(t.Context(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(neighbor); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("neighbor = %q, %v; want %q", got, err, want)
	}
}
