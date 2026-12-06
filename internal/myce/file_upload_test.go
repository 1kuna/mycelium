package myce

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"
)

func uploadTestServer(t *testing.T) (*Queue, *httptest.Server) {
	t.Helper()
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<30, true); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	t.Cleanup(server.Close)
	return q, server
}

func uploadRequest(t *testing.T, server *httptest.Server, method, path string, body []byte, headers map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer test")
	req.Header.Set("Tus-Resumable", "1.0.0")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func declaredUploadHeaders(data []byte, purpose string) (string, map[string]string) {
	sum := sha256.Sum256(data)
	hash := hex.EncodeToString(sum[:])
	b64 := base64.StdEncoding.EncodeToString
	return hash, map[string]string{
		"Upload-Length":   strconv.Itoa(len(data)),
		"Upload-Metadata": "sha256 " + b64([]byte(hash)) + ",purpose " + b64([]byte(purpose)),
	}
}

type uploadBodyGate struct {
	io.Reader
	beforeRead func()
}

func (b uploadBodyGate) Read(p []byte) (int, error) {
	b.beforeRead()
	return b.Reader.Read(p)
}

func TestReleasedCheckpointPatchCompletesAfterStopGrace(t *testing.T) {
	q, clock := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<30, true); err != nil {
		t.Fatal(err)
	}
	m := machine("writer", "fake")
	m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
	s := spec("experiment")
	s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	run := startedProduction(t, q, m, s)
	if err := q.update(func() error {
		if !q.moveAttempt(q.touchJob(run.ID), moveOrder{cause: maintenanceStopCause, why: "fixture stop"}) {
			return errors.New("could not stop the checkpoint writer")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	release := result(run, false)
	release.ReleaseOnly, release.PublicationPending, release.Interrupted = true, true, true
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	handler := API{Queue: q, Token: "test"}.Handler()
	request := func(method, path string, body io.Reader, size int64, headers map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(withFileStoreAttempt(t.Context(), *run), method, path, body)
		r.ContentLength = size
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set("Tus-Resumable", "1.0.0")
		fileStoreSubmissionHeaders(r.Context(), r)
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, r)
		return reply
	}
	data := []byte("final checkpoint bytes")
	hash, headers := declaredUploadHeaders(data, "checkpoint")
	if reply := request(http.MethodPost, filestore.UploadPath, nil, 0, headers); reply.Code != http.StatusCreated {
		t.Fatalf("start upload: HTTP %d %s", reply.Code, reply.Body)
	}
	var read bool
	body := uploadBodyGate{Reader: bytes.NewReader(data), beforeRead: func() {
		if read {
			return
		}
		read = true
		// The handler has already authorized the PATCH. Keep check-ins
		// healthy while the sender stalls past the former publication cutoff.
		for elapsed := time.Second; elapsed <= StopGrace+time.Second; elapsed += time.Second {
			clock.Advance(time.Second)
			machineCheck(t, q, m)
		}
	}}
	reply := request(http.MethodPatch, filestore.UploadPath+hash, body, int64(len(data)), map[string]string{
		"Content-Type": "application/offset+octet-stream", "Upload-Offset": "0",
	})
	if !read || reply.Code != http.StatusNoContent || reply.Header().Get("Upload-Offset") != strconv.Itoa(len(data)) {
		t.Fatalf("authorized PATCH finished with HTTP %d offset=%q, body read=%t", reply.Code, reply.Header().Get("Upload-Offset"), read)
	}
	if pending := job(t, q, run.ID); pending.State != "stopping" || pending.Attempt != run.Attempt || !pending.ReleaseConfirmed {
		t.Fatalf("PATCH outlived its file custody: state=%s attempt=%d released=%t", pending.State, pending.Attempt, pending.ReleaseConfirmed)
	}
	if err := q.files.verify(t.Context(), filestore.RefOf(data)); err != nil {
		t.Fatal(err)
	}
}

// A final placement slower than the client's progress period runs beside the
// 102 responses; neither may touch the other's headers (run with -race).
func TestSlowFinalPlacementSendsProgressWithoutSharingHeaders(t *testing.T) {
	q, server := uploadTestServer(t)
	q.files.Store.SyncDir = func(dir string) error {
		if filepath.Base(dir) == "blobs" {
			time.Sleep(time.Second)
		}
		return filestore.SyncDir(dir)
	}
	data := []byte("input bytes placed slowly")
	hash, headers := declaredUploadHeaders(data, jobInputUploadPurpose)
	headers["X-Myce-Project"] = "p"
	headers["Content-Type"] = "application/offset+octet-stream"
	headers["X-Myce-Upload-Finalizing"] = "1"
	headers["X-Myce-Upload-Progress"] = "250ms"
	resp := uploadRequest(t, server, http.MethodPost, filestore.UploadPath, data, headers)
	if resp.StatusCode != http.StatusCreated || resp.Header.Get(filestore.VerifiedUploadHeader) != hash {
		t.Fatalf("slow final upload = %s verified=%q, want 201 verified=%s", resp.Status, resp.Header.Get(filestore.VerifiedUploadHeader), hash)
	}
}

// A sender that goes silent mid-PATCH gives up its upload when the resumed
// PATCH asks; the resume does not wait for TCP to notice the dead peer.
func TestResumedPatchTakesUploadFromSilentSender(t *testing.T) {
	q, server := uploadTestServer(t)
	data := bytes.Repeat([]byte("resumable "), 100_000)
	hash, headers := declaredUploadHeaders(data, "")
	if resp := uploadRequest(t, server, http.MethodPost, filestore.UploadPath, nil, headers); resp.StatusCode != http.StatusCreated {
		t.Fatal("create:", resp.Status)
	}

	silent, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	_, err = fmt.Fprintf(silent, "PATCH %s%s HTTP/1.1\r\nHost: queue\r\nAuthorization: Bearer test\r\nTus-Resumable: 1.0.0\r\n"+
		"Content-Type: application/offset+octet-stream\r\nUpload-Offset: 0\r\nContent-Length: %d\r\n\r\n", filestore.UploadPath, hash, len(data))
	if err != nil {
		t.Fatal(err)
	}
	lockFile := filepath.Join(q.files.root, "uploads", hash+".lock")
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(lockFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the silent PATCH never took the upload lock")
		}
	}

	start := time.Now()
	resp := uploadRequest(t, server, http.MethodPatch, filestore.UploadPath+hash, data, map[string]string{
		"Content-Type": "application/offset+octet-stream", "Upload-Offset": "0",
	})
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get("Upload-Offset") != strconv.Itoa(len(data)) {
		t.Fatalf("resumed PATCH = %s offset=%s after %s", resp.Status, resp.Header.Get("Upload-Offset"), time.Since(start))
	}
	if waited := time.Since(start); waited > 10*time.Second {
		t.Fatalf("resumed PATCH waited %s behind the silent sender", waited)
	}
}

// Bundle bytes are new store bytes: they pass the same admission as uploads,
// without the production share.
func TestBundleWriteNeedsStoreRoom(t *testing.T) {
	q, _ := fixture(t)
	q.fileStoreProductionReserve = 1 << 10
	if err := q.ConfigureFileStore(t.TempDir(), 2<<10, true); err != nil {
		t.Fatal(err)
	}
	fits := EnvironmentRecipe{Files: map[string][]byte{"a": bytes.Repeat([]byte{1}, 256)}}
	if err := q.files.freezeRecipe(&fits, nil); err != nil || fits.FilesRef == nil {
		t.Fatal("a bundle that fits outside the production share was refused:", err)
	}
	reserved := EnvironmentRecipe{Files: map[string][]byte{"b": bytes.Repeat([]byte{2}, 900)}}
	var refusal *HTTPError
	if err := q.files.freezeRecipe(&reserved, nil); !errors.As(err, &refusal) || refusal.Code != "file_store_capacity" {
		t.Fatalf("a bundle reaching into the production share = %v, want file_store_capacity", err)
	}
	if reserved.FilesRef != nil {
		t.Fatal("a refused bundle got a reference")
	}
}

func TestFileStoreRefusalRequestsDiskReclaim(t *testing.T) {
	const gib = 1 << 30
	const total = 1 << 40
	floor := jobfiles.DiskFloor(total)
	for _, tc := range []struct {
		name, class string
		need        int64
		target      uint64 // Free bytes above the disk floor, including open uploads.
		refused     bool
	}{
		{name: "reserve blocks ordinary write", class: "experiment", need: gib, target: 18 * gib, refused: true},
		{name: "production can use reserve", class: "production", need: gib},
		{name: "disk blocks production write", class: "production", need: 9 * gib, target: 10 * gib, refused: true},
		{name: "quota blocks ordinary write", class: "experiment", need: 16 * gib, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			q.fileStoreProductionReserve = 16 * gib
			if err := q.ConfigureFileStore(t.TempDir(), 32*gib, true); err != nil {
				t.Fatal(err)
			}
			var free atomic.Uint64
			free.Store(floor + 9*gib)
			q.files.diskProbe = func(string) (DiskReading, error) {
				return DiskReading{Volume: "fixture", TotalBytes: total, FreeBytes: free.Load()}, nil
			}
			m := machine("worker", "fake", q.diskHost)
			check(t, q, m, nil)
			server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
			defer server.Close()
			hash, headers := declaredUploadHeaders([]byte("pending"), "")
			headers["Upload-Length"] = strconv.Itoa(gib)
			if resp := uploadRequest(t, server, http.MethodPost, filestore.UploadPath, nil, headers); resp.StatusCode != http.StatusCreated {
				t.Fatalf("declare open upload %s: %s", hash, resp.Status)
			}
			client := Client{URL: server.URL, Token: "test"}
			ctx := WithFileStoreSubmission(t.Context(), Spec{Project: "fixture", Class: tc.class})
			ref := filestore.RefOf([]byte("new output"))
			ref.SizeBytes = tc.need
			files := FileManifest{"output": ref}
			err := client.PreflightFileStore(ctx, files)
			if (err != nil) != tc.refused || (tc.refused && !fileStoreLimitRefusal(err)) {
				t.Fatalf("preflight = %v, want capacity refusal: %t", err, tc.refused)
			}
			demand := func() []workerDiskDemand {
				t.Helper()
				var out []workerDiskDemand
				path := "/api/workers/disk-demand?compiler_volume=" + diskVolumeID(q.diskHost, "fixture")
				if err := client.Call(t.Context(), "POST", path, workerDiskDemandRequest{Machine: m.ID, Session: m.Session}, &out); err != nil {
					t.Fatal(err)
				}
				return out
			}
			if tc.target == 0 {
				if got := demand(); len(got) != 0 {
					t.Fatalf("worker got disk demand for a write that disk cleanup cannot help: %+v", got)
				}
				return
			}
			want := workerFileStorePressure{TargetFreeBytes: floor + tc.target, ShortfallBytes: tc.target - 9*gib, BlockedWrite: true}
			got := demand()
			if len(got) != 1 || got[0].FileStore == nil || *got[0].FileStore != want {
				var pressure *workerFileStorePressure
				if len(got) == 1 {
					pressure = got[0].FileStore
				}
				t.Fatalf("worker pressure = %+v, want %+v", pressure, want)
			}
			free.Store(want.TargetFreeBytes)
			if got := demand(); len(got) != 0 {
				t.Fatalf("worker still got pressure at the target: %+v", got)
			}
			if err := client.PreflightFileStore(ctx, files); err != nil {
				t.Fatalf("preflight still refused at the target: %v", err)
			}
		})
	}
}

// A reopened store counts the bytes it already holds before it admits a
// write, and a sweep's walk keeps what was placed while it walked.
func TestStoredBytesCountedFromOpen(t *testing.T) {
	root := t.TempDir()
	first, _ := fixture(t)
	if err := first.ConfigureFileStore(root, 2000, true); err != nil {
		t.Fatal(err)
	}
	held := bytes.Repeat([]byte{3}, 1500)
	if err := first.files.Put(t.Context(), filestore.RefOf(held), bytes.NewReader(held)); err != nil {
		t.Fatal(err)
	}
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(root, 2000, true); err != nil {
		t.Fatal(err)
	}
	var err error
	var refusal *HTTPError
	if err := q.files.admit(t.Context(), 600, true); !errors.As(err, &refusal) || refusal.Code != "file_store_capacity" {
		t.Fatalf("admitting past the limit with 1500 bytes held = %v, want file_store_capacity", err)
	}
	if got := q.files.capacity().UsedBytes; got != 1500 {
		t.Fatalf("used bytes after open = %d, want 1500", got)
	}
	err = q.files.recount(func() (uint64, error) {
		q.files.stored.Add(100) // Placed while the sweep walked.
		return 1000, nil
	})
	if got := q.files.capacity().UsedBytes; err != nil || got != 1100 {
		t.Fatalf("used bytes after a sweep = %d (%v), want the walk's 1000 plus 100 placed meanwhile", got, err)
	}
}
