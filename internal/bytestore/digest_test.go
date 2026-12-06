package bytestore

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tus/tusd/v2/pkg/filelocker"
)

func digestUploads(t *testing.T, root string) Uploads {
	t.Helper()
	store, err := Open(root, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	allow := func(*http.Request, Ref) error { return nil }
	return Uploads{Store: store, Locks: filelocker.New(filepath.Join(root, "uploads")), Authorize: allow, Admit: allow,
		Placed: func(*http.Request, Ref, bool) (http.Header, error) { return nil, nil },
		Respond: func(w http.ResponseWriter, _ any, err error) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}}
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
	written, known := changeTime(data)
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
		stamp, ok := changeTime(st)
		if ok && written.Before(stamp) {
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
