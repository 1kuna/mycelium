package bytestore

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	mux := http.NewServeMux()
	mux.Handle(UploadPath, uploads)
	mux.HandleFunc("GET "+BlobPath+"{hash}", func(w http.ResponseWriter, r *http.Request) {
		store.ServeBlob(w, r, r.PathValue("hash"), false, func(string) bool { return false }, allow, respond)
	})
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

// A queue that stopped after the last byte holds the full offset and either
// no blob (before placement) or the blob and a stale record (before clearing
// it). The final PATCH that Send always makes finishes both.
func TestFullyWrittenUnplacedUploadFinishes(t *testing.T) {
	for _, placed := range []bool{false, true} {
		f := newFixture(t)
		data := []byte("written but never placed")
		ref := RefOf(data)
		if err := f.store.createUpload(declared(ref)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f.store.uploadPath(ref.SHA256), data, 0600); err != nil {
			t.Fatal(err)
		}
		if placed {
			if err := os.Rename(f.store.uploadPath(ref.SHA256), f.store.BlobPath(ref.SHA256)); err != nil {
				t.Fatal(err)
			}
		}
		if info, err := f.store.readUpload(ref.SHA256); err != nil || info.Offset != ref.SizeBytes {
			t.Fatalf("placed=%v setup offset = %d (%v), want the full size", placed, info.Offset, err)
		}
		resp, err := f.transfer.Request(t.Context(), http.MethodPatch, UploadPath+ref.SHA256, http.NoBody, map[string]string{
			"Tus-Resumable": tusVersion, "Content-Type": tusContent, "Upload-Offset": strconv.Itoa(len(data))})
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent || resp.Header.Get("Upload-Offset") != strconv.Itoa(len(data)) {
			t.Fatalf("placed=%v final PATCH = %s offset=%s", placed, resp.Status, resp.Header.Get("Upload-Offset"))
		}
		if _, err := f.store.readUpload(ref.SHA256); !errors.Is(err, os.ErrNotExist) || f.store.Has(ref) != nil {
			t.Fatalf("placed=%v kept its record or lost its blob: %v", placed, err)
		}
	}
}

func digestUploads(t *testing.T, root string) Uploads {
	t.Helper()
	store, err := Open(root, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	allow := func(*http.Request, Ref) error { return nil }
	return Uploads{Store: store, Locks: filelocker.New(filepath.Join(root, "uploads")), Authorize: allow, Admit: allow,
		Placed: func(*http.Request, Ref, bool) (http.Header, error) { return nil, nil },
		Error:  func(w http.ResponseWriter, err error) { http.Error(w, err.Error(), http.StatusInternalServerError) }}
}

func digestContent(size int) ([]byte, Ref) {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i*7 + i/251)
	}
	return b, RefOf(b)
}

func digestCreate(t *testing.T, u Uploads, ref Ref) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, UploadPath, nil)
	r.Header.Set("Tus-Resumable", tusVersion)
	r.Header.Set("Upload-Length", strconv.FormatInt(ref.SizeBytes, 10))
	r.Header.Set("Upload-Metadata", "sha256 "+base64.StdEncoding.EncodeToString([]byte(ref.SHA256)))
	w := httptest.NewRecorder()
	u.ServeHTTP(w, r)
	if w.Code != http.StatusCreated {
		t.Fatal(w.Code, w.Body.String())
	}
}

// digestPatch sends one PATCH and counts the reads of stored bytes it made.
func digestPatch(u Uploads, ref Ref, offset int64, body []byte) (*httptest.ResponseRecorder, int64) {
	var reads atomic.Int64
	ctx := WithProgress(context.Background(), func() { reads.Add(1) })
	r := httptest.NewRequest(http.MethodPatch, UploadPath+ref.SHA256, bytes.NewReader(body)).WithContext(ctx)
	r.Header.Set("Tus-Resumable", tusVersion)
	r.Header.Set("Content-Type", tusContent)
	r.Header.Set("Upload-Offset", strconv.FormatInt(offset, 10))
	w := httptest.NewRecorder()
	u.ServeHTTP(w, r)
	return w, reads.Load()
}

func digestSend(t *testing.T, u Uploads, ref Ref, data []byte, from, to, chunk int) {
	t.Helper()
	for at := from; at < to; at += chunk {
		end := min(at+chunk, to)
		w, reads := digestPatch(u, ref, int64(at), data[at:end])
		if w.Code != http.StatusNoContent {
			t.Fatalf("PATCH at %d: %d %s", at, w.Code, w.Body.String())
		}
		if reads != 0 {
			t.Fatalf("PATCH at %d read the upload back %d times", at, reads)
		}
	}
}

// A valid record is newer than the upload. Establish that ordering for tests
// of the fast path even on filesystems that report the same ctime for both writes.
func orderDigestRecord(t *testing.T, path string) {
	t.Helper()
	data, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	_, written, known := stat(data)
	if !known {
		t.Fatal("upload ctime is unavailable")
	}
	record := path + digestSuffix
	deadline := time.Now().Add(time.Second)
	for {
		st, err := os.Stat(record)
		if err != nil {
			t.Fatal(err)
		}
		_, stamp, ok := stat(st)
		if ok && written.time().Before(stamp.time()) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("digest record ctime did not advance")
		}
		now := time.Now()
		if err := os.Chtimes(record, now, now); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
}

// The record vouches only for bytes its writers saw. Wrong bytes, a rewrite of
// recorded bytes by a former writer, or a damaged record all fall back to
// reading the file, which refuses what does not match.
func TestUploadDigestRefusesWhatItDidNotSee(t *testing.T) {
	const chunk = 64 << 10
	for _, mode := range []string{"wrong bytes", "rewritten wrong", "rewritten same", "damaged record", "partial"} {
		t.Run(mode, func(t *testing.T) {
			u := digestUploads(t, t.TempDir())
			data, ref := digestContent(3 * chunk)
			sent := bytes.Clone(data)
			if mode == "wrong bytes" {
				sent[len(sent)-1] ^= 1
			}
			digestCreate(t, u, ref)
			path := u.Store.uploadPath(ref.SHA256)
			digestSend(t, u, ref, sent, 0, chunk, chunk)
			orderDigestRecord(t, path)
			digestSend(t, u, ref, sent, chunk, 2*chunk, chunk)
			orderDigestRecord(t, path)
			switch mode {
			case "rewritten wrong", "rewritten same":
				// A former coordinator's late write lands behind the record.
				late := data[:chunk/2]
				if mode == "rewritten wrong" {
					late = bytes.Repeat([]byte{0xee}, chunk/2)
				}
				f, err := os.OpenFile(path, os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				_, err = f.WriteAt(late, 0)
				if err := errors.Join(err, f.Close()); err != nil {
					t.Fatal(err)
				}
			case "damaged record":
				b, err := os.ReadFile(path + digestSuffix)
				if err != nil {
					t.Fatal(err)
				}
				b[len(b)/2] ^= 1
				if err := os.WriteFile(path+digestSuffix, b, 0600); err != nil {
					t.Fatal(err)
				}
			case "partial":
				w, _ := digestPatch(u, ref, 2*chunk, data[2*chunk:len(data)-1])
				if w.Code != http.StatusNoContent || u.Store.Has(ref) == nil {
					t.Fatal("a partial upload became a file", w.Code)
				}
				return
			}
			w, reads := digestPatch(u, ref, 2*chunk, sent[2*chunk:])
			switch mode {
			case "rewritten same", "damaged record":
				if w.Code != http.StatusNoContent || reads == 0 || u.Store.Has(ref) != nil {
					t.Fatalf("publication without a usable record: %d after %d reads; want 204 after verifying from disk", w.Code, reads)
				}
			default:
				if w.Code != http.StatusBadRequest || w.Header().Get("X-Myce-Error-Code") != "file_upload_integrity" || u.Store.Has(ref) == nil {
					t.Fatalf("mismatched bytes: %d %s, stored=%v", w.Code, w.Body.String(), u.Store.Has(ref) == nil)
				}
			}
		})
	}
}

// The record lives beside the upload, so a successor mounting the store at
// another path continues without reading it back. If continuity was lost,
// verify the content once at placement without rereading unfinished uploads.
func TestUploadDigestSurvivesHandover(t *testing.T) {
	const chunk = 64 << 10
	for _, mode := range []string{"record current", "writer died before its record", "no record"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			u := digestUploads(t, root)
			data, ref := digestContent(4 * chunk)
			sent := 2 * chunk
			digestCreate(t, u, ref)
			path := u.Store.uploadPath(ref.SHA256)
			digestSend(t, u, ref, data, 0, chunk, chunk)
			orderDigestRecord(t, path)
			digestSend(t, u, ref, data, chunk, sent, chunk)
			orderDigestRecord(t, path)
			switch mode {
			case "writer died before its record":
				f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
				if err != nil {
					t.Fatal(err)
				}
				_, err = f.Write(data[sent : sent+chunk])
				if err := errors.Join(err, f.Close()); err != nil {
					t.Fatal(err)
				}
				sent += chunk
			case "no record":
				if err := os.Remove(path + digestSuffix); err != nil {
					t.Fatal(err)
				}
			}
			moved := filepath.Join(t.TempDir(), "elsewhere")
			if err := os.Rename(root, moved); err != nil {
				t.Fatal(err)
			}
			successor := digestUploads(t, moved)
			info, err := successor.Store.readUpload(ref.SHA256)
			if err != nil || info.Offset != int64(sent) {
				t.Fatalf("successor offset %d (%v), want %d", info.Offset, err, sent)
			}
			w, reads := digestPatch(successor, ref, int64(sent), data[sent:len(data)-chunk])
			if w.Code != http.StatusNoContent {
				t.Fatal(w.Code, w.Body.String())
			}
			if reads != 0 {
				t.Fatalf("successor read the upload back %d times", reads)
			}
			if mode == "record current" {
				orderDigestRecord(t, successor.Store.uploadPath(ref.SHA256))
			}
			w, reads = digestPatch(successor, ref, int64(len(data)-chunk), data[len(data)-chunk:])
			if w.Code != http.StatusNoContent || (mode == "record current") != (reads == 0) {
				t.Fatalf("final PATCH after handover: %d after %d reads", w.Code, reads)
			}
			if err := successor.Store.Has(ref); err != nil {
				t.Fatal("blob does not hold the uploaded bytes:", err)
			}
		})
	}
}
