package filestore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tus/tusd/v2/pkg/filelocker"
	tus "github.com/tus/tusd/v2/pkg/handler"
)

type fixture struct {
	store    *Store
	transfer Transfer
	now      time.Time
	mu       sync.Mutex
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	store, err := Open(t.TempDir(), func() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.now })
	if err != nil {
		t.Fatal(err)
	}
	f.store = store
	respond := func(w http.ResponseWriter, err error) { http.Error(w, err.Error(), http.StatusForbidden) }
	allow := func(*http.Request, Ref) error { return nil }
	uploads := Uploads{Store: store, Locks: filelocker.New(filepath.Join(store.Root, "uploads")), Authorize: allow, Admit: allow,
		Placed: func(*http.Request, Ref, bool) (http.Header, error) { return nil, nil }, Error: respond}
	blobs := Blobs{Store: store, Head: allow, Error: respond, Gone: func(*http.Request, string) bool { return false }}
	mux := http.NewServeMux()
	mux.Handle(UploadPath, uploads)
	mux.HandleFunc("GET "+BlobPath+"{hash}", func(w http.ResponseWriter, r *http.Request) { blobs.Serve(w, r, r.PathValue("hash"), false) })
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	f.transfer = Transfer{
		Request: func(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error) {
			req, err := http.NewRequestWithContext(ctx, method, server.URL+path, body)
			if err != nil {
				return nil, err
			}
			for k, v := range headers {
				req.Header.Set(k, v)
			}
			return server.Client().Do(req)
		},
		Error: func(r *http.Response, message string) error {
			return errors.New(message + ": " + r.Status + " " + r.Header.Get("X-Myce-Error-Code"))
		},
	}
	return f
}

func (f *fixture) advance(d time.Duration) { f.mu.Lock(); f.now = f.now.Add(d); f.mu.Unlock() }

// Stored files age in the store's clock, the queue's injected one.
func (f *fixture) age(t *testing.T, path string) {
	t.Helper()
	now := f.store.Now()
	if err := os.Chtimes(path, now, now); err != nil {
		t.Fatal(err)
	}
}

func TestSendDownloadAndSweep(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	data := bytes.Repeat([]byte("mycelium "), ChunkBytes/4)
	ref := RefOf(data)
	if err := f.transfer.Send(ctx, bytes.NewReader(data), ref, "job-input"); err != nil {
		t.Fatal(err)
	}
	if err := f.transfer.Send(ctx, bytes.NewReader(data), ref, "job-input"); err != nil {
		t.Fatal("a second send of stored bytes failed:", err)
	}
	empty := RefOf(nil)
	if err := f.transfer.Send(ctx, bytes.NewReader(nil), empty, ""); err != nil {
		t.Fatal("an empty file did not upload:", err)
	}
	dest := filepath.Join(t.TempDir(), "copy")
	if err := os.WriteFile(dest, data[:1000], 0600); err != nil {
		t.Fatal(err)
	}
	if err := f.transfer.Download(ctx, ref, dest, ""); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("resumed download differs")
	}
	if err := f.transfer.Send(ctx, strings.NewReader("other bytes!!"), ref, ""); err != nil {
		t.Fatal("a stored digest refused a later send:", err)
	}
	other := RefOf([]byte("changed source"))
	if err := f.transfer.Send(ctx, strings.NewReader("changed SOURCE"), other, ""); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("a source that does not match its digest = %v", err)
	}
	if f.store.Has(other) == nil {
		t.Fatal("mismatched bytes were stored")
	}

	live := map[string]bool{ref.SHA256: true}
	isLive := func(hash string) bool { return live[hash] }
	f.age(t, f.store.BlobPath(ref.SHA256))
	f.age(t, f.store.BlobPath(empty.SHA256))
	f.advance(72*time.Hour - time.Second)
	if _, _, err := f.store.Sweep(ctx, 72*time.Hour, isLive); err != nil || f.store.Has(empty) != nil {
		t.Fatal("an unreferenced file went inside its window", err)
	}
	f.advance(2 * time.Second)
	if _, _, err := f.store.Sweep(ctx, 72*time.Hour, isLive); err != nil {
		t.Fatal(err)
	}
	if f.store.Has(empty) == nil || f.store.Has(ref) != nil {
		t.Fatal("the sweep kept an expired file or freed a live one")
	}
	delete(live, ref.SHA256)
	if _, _, err := f.store.Sweep(ctx, 72*time.Hour, isLive); err != nil || f.store.Has(ref) == nil {
		t.Fatal("a released file outlived its window", err)
	}
}

// A blob a sweep moved to trash comes back when someone references it.
func TestSweptBlobReturnsFromTrash(t *testing.T) {
	f := newFixture(t)
	ref := RefOf([]byte("bytes"))
	if err := f.store.Put(t.Context(), ref, strings.NewReader("bytes")); err != nil {
		t.Fatal(err)
	}
	trashed := filepath.Join(f.store.Root, "trash", ref.SHA256+".interrupted")
	if err := os.Rename(f.store.BlobPath(ref.SHA256), trashed); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Has(ref); err != nil {
		t.Fatal("a referenced blob stayed in trash:", err)
	}
}

func TestUnfinishedUploadResumesAndExpires(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	data := bytes.Repeat([]byte{7}, ChunkBytes+10)
	ref := RefOf(data)
	cut := &cutReader{data: data, limit: ChunkBytes / 2}
	if err := f.transfer.Send(ctx, cut, ref, ""); err == nil {
		t.Fatal("a cut source finished")
	}
	info, err := f.store.readUpload(ref.SHA256)
	if err != nil || info.Offset == 0 || info.Offset > ChunkBytes/2 {
		t.Fatalf("accepted offset = %d (%v), want the bytes that arrived before the cut", info.Offset, err)
	}
	if err := f.transfer.Send(ctx, bytes.NewReader(data), ref, ""); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Has(ref); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.readUpload(ref.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a placed upload left its record", err)
	}
	abandoned := RefOf([]byte("never finished"))
	if err := f.store.createUpload(declared(abandoned)); err != nil {
		t.Fatal(err)
	}
	f.advance(73 * time.Hour)
	if _, _, err := f.store.Sweep(ctx, 72*time.Hour, func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.readUpload(abandoned.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("an abandoned upload outlived retention", err)
	}
}

type cutReader struct {
	data  []byte
	limit int
	pos   int
}

func (c *cutReader) Read(p []byte) (int, error) {
	if c.pos >= c.limit {
		return 0, errors.New("source cut")
	}
	n := copy(p, c.data[c.pos:c.limit])
	c.pos += n
	return n, nil
}

func (c *cutReader) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekStart {
		return 0, errors.New("unsupported seek")
	}
	c.pos = int(offset)
	return offset, nil
}

func declared(ref Ref) tus.FileInfo {
	return tus.FileInfo{ID: ref.SHA256, Size: ref.SizeBytes, MetaData: map[string]string{"sha256": ref.SHA256}}
}

// A placement that renamed the bytes to their blob but stopped before clearing
// the upload record finishes when the client resumes at the full offset.
func TestPlacedUploadRecordClearsOnResume(t *testing.T) {
	f := newFixture(t)
	data := []byte("placed before the crash")
	ref := RefOf(data)
	if err := f.store.createUpload(declared(ref)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.store.uploadPath(ref.SHA256), data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(f.store.uploadPath(ref.SHA256), f.store.BlobPath(ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	resp, err := f.transfer.Request(t.Context(), http.MethodPatch, UploadPath+ref.SHA256, http.NoBody, map[string]string{
		"Tus-Resumable": tusVersion, "Content-Type": tusContent, "Upload-Offset": strconv.Itoa(len(data)),
	})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get("Upload-Offset") != strconv.Itoa(len(data)) {
		t.Fatalf("resume of a placed upload = %s offset=%s", resp.Status, resp.Header.Get("Upload-Offset"))
	}
	if _, err := f.store.readUpload(ref.SHA256); !errors.Is(err, os.ErrNotExist) || f.store.Has(ref) != nil {
		t.Fatal("the placed upload kept its record or lost its blob:", err)
	}
}

// A queue that stopped after the last byte but before placing the upload
// holds the full offset and no blob. Send finishes it with the final PATCH.
func TestFullyWrittenUnplacedUploadFinishes(t *testing.T) {
	f := newFixture(t)
	data := []byte("written but never placed")
	ref := RefOf(data)
	if err := f.store.createUpload(declared(ref)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.store.uploadPath(ref.SHA256), data, 0600); err != nil {
		t.Fatal(err)
	}
	if info, err := f.store.readUpload(ref.SHA256); err != nil || info.Offset != ref.SizeBytes {
		t.Fatalf("setup offset = %d (%v), want the full size", info.Offset, err)
	}
	blobs := filepath.Join(f.store.Root, "blobs")
	if err := os.Rename(blobs, blobs+".offline"); err != nil {
		t.Fatal(err)
	}
	resp, err := f.transfer.Request(t.Context(), http.MethodPatch, UploadPath+ref.SHA256, http.NoBody, map[string]string{
		"Tus-Resumable": tusVersion, "Content-Type": tusContent, "Upload-Offset": strconv.Itoa(len(data)),
	})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if code := resp.Header.Get("X-Myce-Error-Code"); resp.StatusCode != http.StatusServiceUnavailable || code != "file_upload_unavailable" {
		t.Fatalf("unavailable blob storage = %s %s", resp.Status, code)
	}
	if err := os.Rename(blobs+".offline", blobs); err != nil {
		t.Fatal(err)
	}
	if err := f.transfer.Send(t.Context(), bytes.NewReader(data), ref, ""); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Has(ref); err != nil {
		t.Fatal("the fully written upload was not placed:", err)
	}
}
