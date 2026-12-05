package filestore

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"syscall"
	"time"
)

// Blobs serves stored files by digest. GET supports ranges, so a reader that
// already holds a prefix resumes; the ETag is the digest it must match. HEAD
// tells a client the exact bytes are stored and restarts their window.
type Blobs struct {
	Store *Store
	// Gone reports a digest whose job files expired, answered 410.
	Gone func(*http.Request, string) bool
	// Head authorizes a HEAD that may lead to a new reference.
	Head  func(*http.Request, Ref) error
	Error func(http.ResponseWriter, error)
}

func (b Blobs) Serve(w http.ResponseWriter, r *http.Request, hash string, metadata bool) {
	if (Ref{SHA256: hash}).Validate() != nil {
		http.Error(w, "invalid file", http.StatusBadRequest)
		return
	}
	f, err := b.Store.OpenAny(hash)
	if errors.Is(err, os.ErrNotExist) {
		if b.Gone(r, hash) {
			failure(w, http.StatusGone, "result_expired", "stored job files expired after the retention window")
		} else {
			http.NotFound(w, r)
		}
		return
	}
	if err != nil {
		w.Header().Set("X-Myce-Error-Code", "file_blob_unavailable")
		failure(w, http.StatusServiceUnavailable, "file_blob_unavailable", "queue blob read failed")
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		failure(w, http.StatusServiceUnavailable, "file_blob_unavailable", "queue blob read failed")
		return
	}
	ref := Ref{SHA256: hash, SizeBytes: st.Size()}
	if metadata {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ref)
		return
	}
	if r.Method == http.MethodHead {
		if err := b.Head(r, ref); err != nil {
			b.Error(w, err)
			return
		}
		if err := b.Store.Touch(hash); err != nil {
			failure(w, http.StatusServiceUnavailable, "file_blob_unavailable", "queue blob read failed")
			return
		}
	}
	w.Header().Set("ETag", `"`+hash+`"`)
	w.Header().Set("Cache-Control", "private, immutable")
	http.ServeContent(w, r, hash, time.Time{}, f)
}

// changeTime reads a file's inode change time on the platforms that have one.
func changeTime(info os.FileInfo) (time.Time, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return time.Time{}, false
	}
	v := reflect.ValueOf(st).Elem()
	t := v.FieldByName("Ctim")
	if !t.IsValid() {
		t = v.FieldByName("Ctimespec")
	}
	if !t.IsValid() {
		return time.Time{}, false
	}
	return time.Unix(t.FieldByName("Sec").Int(), t.FieldByName("Nsec").Int()), true
}
