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
)

type BlobRead struct {
	Store        Store
	Hash         string
	Metadata     bool
	Refresh      bool
	Scoped       bool
	Now          func() time.Time
	Restore      func(string)
	Expired      func(context.Context, string) bool
	AcceptHead   func(context.Context, Ref) error
	RefreshHead  func(context.Context, Ref) error
	Sync         func() error
	CommitHead   func(context.Context, Ref) error
	Error        func(http.ResponseWriter, error)
	StorageError func(http.ResponseWriter, string, error)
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
		b.StorageError(w, "store_open", err)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		b.StorageError(w, "store_stat", err)
		return
	}
	ref := Ref{SHA256: b.Hash, SizeBytes: info.Size()}
	if b.Metadata {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ref)
		return
	}
	actual, err := Copy(r.Context(), io.Discard, f, ref.SizeBytes)
	if err == nil && actual != ref {
		err = ErrIntegrity
	}
	if err != nil {
		b.StorageError(w, "store_verify", err)
		return
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		b.StorageError(w, "store_seek", err)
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
			b.StorageError(w, "store_sync", err)
			return
		}
	}
	if b.Sync != nil {
		if err := b.Sync(); err != nil {
			b.StorageError(w, "store_sync", err)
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
