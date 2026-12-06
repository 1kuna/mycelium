package myce_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/myce"
	"mycelium/internal/scenario"
)

// cutConnection drops one request's connection after the handler has read
// limit body bytes, as a failing network would: the client gets no reply.
type cutConnection struct {
	next    http.Handler
	mu      sync.Mutex
	cut     func(*http.Request) (limit int64, ok bool)
	offsets []string // Upload-Offset of every PATCH, in order.
	ranges  []string // Range of every blob GET, in order.
}

type silentWriter struct{ header http.Header }

func (w *silentWriter) Header() http.Header         { return w.header }
func (w *silentWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *silentWriter) WriteHeader(int)             {}

func (c *cutConnection) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	if r.Method == http.MethodPatch {
		c.offsets = append(c.offsets, r.Header.Get("Upload-Offset"))
	}
	if r.Method == http.MethodGet {
		c.ranges = append(c.ranges, r.Header.Get("Range"))
	}
	limit, cut := c.cut(r)
	c.mu.Unlock()
	if !cut {
		c.next.ServeHTTP(w, r)
		return
	}
	r.Body = io.NopCloser(io.MultiReader(io.LimitReader(r.Body, limit), errReader{}))
	c.next.ServeHTTP(&silentWriter{header: http.Header{}}, r)
	conn, _, err := http.NewResponseController(w).Hijack()
	if err == nil {
		conn.Close()
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func fileTransferQueue(t *testing.T, cut func(*http.Request) (int64, bool)) (myce.Client, *cutConnection) {
	t.Helper()
	root := t.TempDir()
	queue, err := myce.Open(filepath.Join(root, "state", "queue.db"), filepath.Join(root, "checkpoints"), myce.RealClock{},
		myce.WithCheckpointAvailability(func() bool { return true }),
		myce.WithFileStore(filepath.Join(root, "files"), 1<<30, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := queue.Close(); err != nil {
			t.Error(err)
		}
	})
	proxy := &cutConnection{next: myce.API{Queue: queue, Token: scenario.Token}.Handler(), cut: cut}
	server := httptest.NewServer(proxy)
	t.Cleanup(server.Close)
	client := myce.Client{URL: server.URL, Token: scenario.Token, HTTP: server.Client(),
		Pause: func(ctx context.Context, _ time.Duration) error { return ctx.Err() }}
	return client, proxy
}

func transferPayload(t *testing.T, size int) (string, myce.FileRef, []byte) {
	t.Helper()
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i * 7 % 251)
	}
	sum := sha256.Sum256(data)
	path := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path, myce.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(size)}, data
}

func TestImportStagedInputsBlobHead(t *testing.T) {
	for _, tc := range []struct {
		name          string
		status, heads int
	}{
		{"transient", http.StatusServiceUnavailable, 2},
		{"forbidden", http.StatusForbidden, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, ref, _ := transferPayload(t, 64)
			var preflights, claims, heads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/api/files/preflight":
					preflights.Add(1)
					w.WriteHeader(http.StatusNoContent)
				case r.Method == http.MethodPost && r.URL.Path == "/api/files/input-claims":
					claims.Add(1)
					_, _ = io.WriteString(w, `{"id":"claim"}`)
				case r.Method == http.MethodHead && r.URL.Path == "/api/files/blobs/"+ref.SHA256:
					if heads.Add(1) == 1 {
						if tc.status == http.StatusServiceUnavailable {
							w.Header().Set("X-Myce-Error-Code", "file_blob_unavailable")
						}
						w.WriteHeader(tc.status)
						return
					}
					w.Header().Set("Content-Length", strconv.FormatInt(ref.SizeBytes, 10))
					w.Header().Set("ETag", `"`+ref.SHA256+`"`)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client := myce.Client{URL: server.URL, HTTP: server.Client(),
				Pause: func(ctx context.Context, _ time.Duration) error { return ctx.Err() }}
			_, err := client.ImportStagedInputs(ctx, myce.Spec{}, map[string]myce.StagedInput{
				"payload": {Path: path, Name: "payload", Ref: ref},
			}, "payload", nil)
			if tc.status == http.StatusForbidden {
				var refusal *myce.HTTPError
				if !errors.As(err, &refusal) || refusal.Status != tc.status {
					t.Fatalf("expected HTTP %d, got %v", tc.status, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if preflights.Load() != 1 || int(claims.Load()) != tc.heads || int(heads.Load()) != tc.heads {
				t.Fatalf("preflight, claim, HEAD counts = %d, %d, %d; want 1, %d, %d",
					preflights.Load(), claims.Load(), heads.Load(), tc.heads, tc.heads)
			}
		})
	}
}

// Property: an upload cut part way resumes from the queue's durable offset
// instead of sending the whole file again, and the result is the exact file.
func TestUploadResumesAfterConnectionLoss(t *testing.T) {
	const size, cutAt = 9 << 20, 6 << 20
	var once sync.Once
	client, proxy := fileTransferQueue(t, func(r *http.Request) (int64, bool) {
		cut := false
		if r.Method == http.MethodPatch && r.Header.Get("Upload-Offset") != "0" {
			once.Do(func() { cut = true })
		}
		offset, _ := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
		return cutAt - offset, cut
	})
	path, ref, data := transferPayload(t, size)
	if _, err := client.UploadLocalFile(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "copy")
	if err := client.DownloadFile(t.Context(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, data) {
		t.Fatal("uploaded file does not match its source", err)
	}
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	// The bytes read before the cut are durable; the next request starts there.
	resumed := false
	for i, offset := range proxy.offsets {
		resumed = resumed || offset == strconv.Itoa(cutAt)
		if offset == "0" && i > 0 {
			t.Fatalf("upload restarted from zero after the cut: offsets %v", proxy.offsets)
		}
	}
	if !resumed {
		t.Fatalf("upload did not resume from the durable offset %d: offsets %v", cutAt, proxy.offsets)
	}
}

// Property: a download continues from the verified bytes already on disk,
// and a held prefix that is not the file is never accepted as the file.
func TestDownloadResumesFromHeldBytes(t *testing.T) {
	client, proxy := fileTransferQueue(t, func(*http.Request) (int64, bool) { return 0, false })
	path, ref, data := transferPayload(t, 3<<20)
	if _, err := client.UploadLocalFile(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	const held = 1 << 20
	dest := filepath.Join(t.TempDir(), "partial")
	if err := os.WriteFile(dest, data[:held], 0600); err != nil {
		t.Fatal(err)
	}
	if err := client.DownloadFile(t.Context(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, data) {
		t.Fatal("resumed download does not match the file", err)
	}
	proxy.mu.Lock()
	ranges := append([]string(nil), proxy.ranges...)
	proxy.mu.Unlock()
	if len(ranges) == 0 || ranges[len(ranges)-1] != "bytes="+strconv.Itoa(held)+"-" {
		t.Fatalf("download did not resume from the held bytes: ranges %q", ranges)
	}

	wrong := filepath.Join(t.TempDir(), "wrong")
	corrupt := bytes.Repeat([]byte{0xff}, held)
	if err := os.WriteFile(wrong, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; ; attempt++ {
		err := client.DownloadFile(t.Context(), ref, wrong)
		got, readErr := os.ReadFile(wrong)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if err == nil {
			if !bytes.Equal(got, data) {
				t.Fatal("a wrong held prefix was accepted as the file")
			}
			break
		}
		// A refused prefix may cost one failed call; the next one must succeed.
		if attempt > 0 {
			t.Fatal(err)
		}
	}
}
