package jobfiles

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"mycelium/internal/filestore"
)

type BlobRead struct {
	Store       Store
	Hash        string
	Metadata    bool
	Refresh     bool
	Scoped      bool
	Now         func() time.Time
	Restore     func(string)
	Expired     func(context.Context, string) bool
	AcceptHead  func(context.Context, Ref) error
	RefreshHead func(context.Context, Ref) error
	Sync        func() error
	CommitHead  func(context.Context, Ref) error
	Error       func(http.ResponseWriter, error)
}

func (b BlobRead) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if (Ref{SHA256: b.Hash}).Validate() != nil {
		http.Error(w, "invalid file", http.StatusBadRequest)
		return
	}
	b.Restore(b.Hash)
	f, err := b.Store.openBlob(b.Hash)
	if errors.Is(err, os.ErrNotExist) {
		if b.Expired(r.Context(), b.Hash) {
			writeFailure(w, http.StatusGone, "result_expired", "stored job files expired after the retention window")
		} else {
			http.NotFound(w, r)
		}
		return
	}
	if err != nil {
		blobUnavailable(w, "store_open")
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		blobUnavailable(w, "store_stat")
		return
	}
	ref := Ref{SHA256: b.Hash, SizeBytes: info.Size()}
	if b.Metadata {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ref)
		return
	}
	actual, err := filestore.Copy(r.Context(), io.Discard, f, ref.SizeBytes)
	if err != nil || actual != ref {
		blobUnavailable(w, "store_verify")
		return
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		blobUnavailable(w, "store_seek")
		return
	}
	if b.Refresh {
		if err := b.AcceptHead(r.Context(), ref); err != nil {
			b.Error(w, err)
			return
		}
		if b.RefreshHead != nil {
			err = b.RefreshHead(r.Context(), ref)
		} else {
			err = b.refresh(ref)
		}
		if err != nil {
			blobUnavailable(w, "store_sync")
			return
		}
	}
	if b.Sync != nil {
		if err := b.Sync(); err != nil {
			blobUnavailable(w, "store_sync")
			return
		}
	}
	if b.Refresh {
		if err := b.CommitHead(r.Context(), ref); err != nil {
			b.Error(w, err)
			return
		}
	}
	w.Header().Set("ETag", `"`+b.Hash+`"`)
	if !b.Scoped {
		w.Header().Set("Cache-Control", "private, immutable")
	}
	http.ServeContent(w, r, b.Hash, time.Time{}, f)
}

func (b BlobRead) refresh(ref Ref) error {
	root, err := os.OpenRoot(b.Store.Dir)
	if err != nil {
		return err
	}
	return errors.Join(touch(root, filepath.Join("blobs", ref.SHA256), b.Now()), syncDir(root, "blobs"), root.Close())
}

func blobUnavailable(w http.ResponseWriter, operation string) {
	w.Header().Set("X-Myce-Storage-Operation", operation)
	writeFailure(w, http.StatusServiceUnavailable, "file_blob_unavailable", "queue blob read failed")
}
