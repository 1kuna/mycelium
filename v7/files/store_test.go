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
			r.Body = &cutBody{ReadCloser: r.Body, left: r.ContentLength / 2}
		}
	}
	if v := r.Header.Get("Range"); v != "" {
		c.ranges = append(c.ranges, v)
	}
	c.mu.Unlock()
	res, err := c.base.RoundTrip(r)
	if err == nil && r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, blobsPath) && !c.cut && res.ContentLength > 1 {
		c.cut = true
		res.Body = &cutBody{ReadCloser: res.Body, left: res.ContentLength / 2}
	}
	return res, err
}

func TestUploadCutAtHalfResumesFromServerOffset(t *testing.T) {
	q := newQueueSide(t)
	// The retry may land on an older queue that doesn't advertise joining.
	cut := &cutTransport{base: q.srv.Client().Transport}
	transport := rivalTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPatch {
			wantJoin := !cut.cut
			if (req.Header.Get(joinUpload) == "1") != wantJoin || (req.Header.Get("Expect") == "100-continue") != wantJoin {
				t.Errorf("wrong negotiation at offset %s", req.Header.Get("Upload-Offset"))
			}
		}
		res, err := cut.RoundTrip(req)
		if err == nil && req.Method == http.MethodPost && cut.cut {
			res.Header.Del(joinUpload)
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

func TestStorageUploadPeakBytes(t *testing.T) {
	trial, err := NewStorageTrial(t.TempDir(), "three", []string{"first", "second", "third"})
	if err != nil {
		t.Fatal(err)
	}
	defer trial.Close()
	trial.budget = nil
	store, err := trial.OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	q := serveQueueSide(t, store)
	const chunk = 128 << 10
	data := pattern(4 * chunk)
	ref := refOf(data)
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	baseline := make(map[*trialBase]uint64)
	peak := make(map[*trialBase]uint64)
	first := make(map[*trialBase]os.FileInfo)
	for _, b := range trial.bases {
		baseline[b] = treeBytes(b.root.Name())
	}
	for offset := 0; offset < len(data); offset += chunk {
		res := rawRequest(t, q, http.MethodPatch, uploadsPath+ref.SHA256, data[offset:offset+chunk], map[string]string{
			"Tus-Resumable": tusVersion, "Upload-Offset": strconv.Itoa(offset), "Content-Type": tusContent,
		})
		if res.StatusCode != http.StatusNoContent || res.Header.Get("Upload-Offset") != strconv.Itoa(offset+chunk) {
			t.Fatalf("PATCH at %d: %s %v", offset, res.Status, res.Header)
		}
		for i, b := range trial.bases {
			used := treeBytes(b.root.Name()) - baseline[b]
			peak[b] = max(peak[b], used)
			if i >= trial.required {
				continue
			}
			if used != uint64(offset+chunk) {
				t.Fatalf("%s kept %d bytes for %d accepted bytes", b.host, used, offset+chunk)
			}
			// The same file must grow through the PATCHes and become the
			// final blob. Sampling after each reply alone misses a temporary copy.
			name := trialName("prefix/" + ref.SHA256)
			if offset+chunk == len(data) {
				name = ref.SHA256
			}
			info, err := b.root.Stat(name)
			if err != nil {
				t.Fatal(err)
			}
			if offset == 0 {
				first[b] = info
			} else if !os.SameFile(first[b], info) {
				t.Fatalf("%s copied the accumulated prefix at %d", b.host, offset)
			}
		}
	}
	for i, b := range trial.bases {
		t.Logf("%s peak %d bytes", b.host, peak[b])
		want := uint64(0)
		if i < trial.required {
			want = uint64(len(data))
		}
		if peak[b] != want {
			t.Errorf("%s peak %d bytes, want %d", b.host, peak[b], want)
		}
	}
	readBlob(t, q.store, ref, string(data))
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
		"Upload-Metadata": "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256)) + ",purpose " + base64.StdEncoding.EncodeToString([]byte("job-input")),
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
	data := pattern(100_000)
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

	// A download cut short resumes from the bytes already here.
	cut := &cutTransport{base: q.srv.Client().Transport}
	tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: cut})
	dest := t.TempDir() + "/out/data.bin"
	writeFile(t, dest+".myce-part", data[:30_000])
	if err := tr.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("resumed download differs")
	}
	if len(cut.ranges) != 2 || cut.ranges[0] != "bytes=30000-" || cut.ranges[1] != "bytes=65000-" {
		t.Fatalf("ranges %v", cut.ranges)
	}

	// A wrong prefix is caught by the digest and fetched again from zero.
	writeFile(t, dest+".myce-part", bytes.Repeat([]byte{9}, 500))
	os.Remove(dest)
	if err := tr.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("download after a bad prefix differs")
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
	for _, name := range []string{"sync", "full partial", "write"} {
		t.Run(name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "blob")
			if name == "full partial" {
				writeFile(t, dest+".myce-part", data)
			}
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

type downloadFailure struct {
	op          string
	err         error
	class, code string
}

func TestInputDownloadReleasesStagingAfterPersistentLocalFailure(t *testing.T) {
	checkDownloadFailures(t, []downloadFailure{
		{"sync", syscall.EIO, "io_error", ""},
		{"sync", syscall.ENOSPC, "host", contract.CauseDiskHeadroom},
		{"write", syscall.EIO, "io_error", ""},
		{"write", syscall.ENOSPC, "host", contract.CauseDiskHeadroom},
	})
}

func checkDownloadFailures(t *testing.T, cases []downloadFailure) {
	t.Helper()
	q := newQueueSide(t)
	data := pattern(4096)
	ref := q.storeBytes(t, data)
	for _, tc := range cases {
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
			case "dev-full":
				full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
				if errors.Is(err, os.ErrNotExist) {
					t.Skip("requires /dev/full")
				}
				if err != nil {
					t.Fatal(err)
				}
				defer full.Close()
				tr.writePart = func(_ *os.File, b []byte) (int, error) {
					attempt()
					return full.Write(b)
				}
			}
			sweep := NewSweeper(0).(*sweeper)
			sweep.disk = func(string) (uint64, uint64, error) { return 40*gib + 12*mib, 1000 * gib, nil }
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
	if _, err := os.Stat(dest + ".myce-part"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("next download could reuse the failed partial: %v", err)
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
	failure := errors.New("index unavailable")
	store, err := OpenStore(t.TempDir(), 1, OnStored(func(contract.FileRef) error { return failure }))
	if err != nil {
		t.Fatal(err)
	}
	const body = "accepted after the index commit"
	ref := refOf([]byte(body))
	if err := store.createUpload(ref); err != nil {
		t.Fatal(err)
	}
	st, err := store.readUpload(ref.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	st, err = store.appendUpload(st, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.finishUpload(st); !errors.Is(err, failure) {
		t.Fatalf("completion acknowledged without an indexed blob: %v", err)
	}
	assertHot(t, store, ref, true)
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
		got, err := PutProjectWheel(t.Context(), q.srv.URL, "secret-token", q.srv.Client(), "project", f)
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
