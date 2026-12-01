package jobfiles

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	tus "github.com/tus/tusd/v2/pkg/handler"
)

const (
	uploadPath = "/api/files/uploads/"
	tusVersion = "1.0.0"
	tusContent = "application/offset+octet-stream"
)

// Uploads serves the existing TUS routes and .info records. Queue state is
// accessed through short callbacks. The digest lock protects only this upload.
type Uploads struct {
	Store Store
	Locks tus.Locker
	Now   func() time.Time

	Protect       func(context.Context, string) (func(), error)
	Authorize     func(context.Context, Ref, bool) (context.Context, error)
	Admit         func(context.Context, Ref) (finish func(created bool), err error)
	Record        func(context.Context, Ref, string, bool) error
	Commit        func(context.Context, Ref, string) (http.Header, error)
	Error         func(http.ResponseWriter, error)
	ReadProgress  func(context.Context)
	SyncDirectory func(string) error
	Link          func(*os.Root, string, string) error
	ReportFailure func(method, digest, operation string, status int, offset, length int64, err error)
}

func (u Uploads) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Tus-Resumable", tusVersion)
	if r.Method == http.MethodOptions {
		w.Header().Set("Tus-Version", tusVersion)
		w.Header().Set("Tus-Extension", "creation,creation-with-upload")
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Header.Get("Tus-Resumable") != tusVersion {
		writeFailure(w, http.StatusPreconditionFailed, "file_upload_version_unsupported", "missing or unsupported Tus-Resumable version")
		return
	}

	id := strings.TrimPrefix(r.URL.Path, uploadPath)
	if id != "" && (Ref{SHA256: id}).Validate() != nil {
		invalidUpload(w)
		return
	}
	if r.Context().Err() != nil {
		interruptedUpload(w)
		return
	}
	var info tus.FileInfo
	var err error
	switch {
	case id == "" && r.Method == http.MethodPost:
		info, err = uploadInfo(r)
		if err != nil {
			invalidUpload(w)
			return
		}
		id = info.ID
	case id != "" && (r.Method == http.MethodHead || r.Method == http.MethodPatch):
	default:
		writeFailure(w, http.StatusMethodNotAllowed, "file_upload_method_unsupported", "upload method is not supported")
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if u.ReadProgress != nil {
		ctx = context.WithValue(ctx, verificationReadKey{}, u.ReadProgress)
	}
	if u.Protect != nil {
		release, err := u.Protect(ctx, id)
		if err != nil {
			u.Error(w, err)
			return
		}
		defer release()
	}
	if r.Method != http.MethodHead {
		lock, err := u.Locks.NewLock(id)
		if err != nil {
			unavailableUpload(w)
			return
		}
		if err := lock.Lock(ctx, cancel); err != nil {
			writeFailure(w, http.StatusLocked, "file_upload_locked", "upload session is locked")
			return
		}
		defer lock.Unlock()
		// Cancellation alone cannot wake an HTTP read already in progress.
		// Release the digest only after that read and the prefix sync finish.
		interrupted := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(interrupted)
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		})
		defer func() {
			if !stop() {
				<-interrupted
			}
		}()
	}
	root, err := os.OpenRoot(u.Store.Dir)
	if err != nil {
		unavailableUpload(w)
		return
	}
	defer root.Close()
	r = r.WithContext(ctx)
	if r.Method == http.MethodPost {
		u.create(w, r, root, info)
		return
	}
	info, err = readUploadInfo(root, id)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			writeFailure(w, http.StatusNotFound, "file_upload_not_found", "upload session not found; check the verified blob before resuming")
		} else {
			storageFailure(w, http.StatusInternalServerError)
		}
		return
	}
	ctx, err = u.Authorize(ctx, uploadRef(info), true)
	if err != nil {
		u.Error(w, err)
		return
	}
	if r.Method == http.MethodHead {
		now := u.Now()
		_ = root.Chtimes(dataPath(info.ID)+".info", now, now)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Upload-Offset", strconv.FormatInt(info.Offset, 10))
		w.Header().Set("Upload-Length", strconv.FormatInt(info.Size, 10))
		w.Header().Set("Upload-Metadata", tus.SerializeMetadataHeader(info.MetaData))
		w.WriteHeader(http.StatusOK)
		return
	}
	offset, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
	if r.Header.Get("Content-Type") != tusContent || err != nil || offset < 0 {
		invalidUpload(w)
		return
	}
	if offset != info.Offset {
		writeFailure(w, http.StatusConflict, "file_upload_offset_mismatch", "upload offset does not match accepted progress")
		return
	}
	u.write(w, r.WithContext(ctx), root, info, http.StatusNoContent)
}

func uploadInfo(r *http.Request) (tus.FileInfo, error) {
	size, err := strconv.ParseInt(r.Header.Get("Upload-Length"), 10, 64)
	if err != nil || r.Header.Get("Upload-Defer-Length") != "" || r.Header.Get("Upload-Concat") != "" {
		return tus.FileInfo{}, errors.New("invalid upload length")
	}
	meta := map[string]string{}
	for _, pair := range strings.Split(r.Header.Get("Upload-Metadata"), ",") {
		key, encoded, found := strings.Cut(strings.TrimSpace(pair), " ")
		if !found {
			continue
		}
		value, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return tus.FileInfo{}, err
		}
		meta[key] = string(value)
	}
	info := tus.FileInfo{ID: meta["sha256"], Size: size, MetaData: meta}
	return info, uploadRef(info).Validate()
}

func uploadRef(info tus.FileInfo) Ref {
	return Ref{SHA256: info.ID, SizeBytes: info.Size}
}

func dataPath(id string) string { return filepath.Join("uploads", id) }

func readUploadInfo(root *os.Root, id string) (tus.FileInfo, error) {
	path := dataPath(id)
	f, err := OpenRegular(root, path+".info")
	if err != nil {
		return tus.FileInfo{}, err
	}
	defer f.Close()
	var info tus.FileInfo
	if err := json.NewDecoder(f).Decode(&info); err != nil {
		return tus.FileInfo{}, err
	}
	if info.ID != id || info.MetaData["sha256"] != id || info.Size < 0 || info.SizeIsDeferred {
		return tus.FileInfo{}, ErrIntegrity
	}
	data, err := root.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		// Some mounts publish by rename. A crash after that rename can leave
		// this record until the retry has synced and committed the blob.
		data, err = root.Lstat(filepath.Join("blobs", id))
		if err == nil && data.Size() != info.Size {
			return tus.FileInfo{}, ErrIntegrity
		}
	}
	if err != nil {
		return tus.FileInfo{}, err
	}
	if !data.Mode().IsRegular() || data.Size() > info.Size {
		return tus.FileInfo{}, ErrIntegrity
	}
	info.Offset = data.Size()
	return info, nil
}

func (u Uploads) create(w http.ResponseWriter, r *http.Request, root *os.Root, info tus.FileInfo) {
	ref := uploadRef(info)
	ctx, err := u.Authorize(r.Context(), ref, false)
	if err != nil {
		u.Error(w, err)
		return
	}
	w.Header().Set("Location", uploadPath+info.ID)
	purpose := info.MetaData["purpose"]
	f, blobErr := u.Store.Open(ctx, ref)
	if blobErr == nil {
		blobErr = f.Close()
	}
	existing, uploadErr := readUploadInfo(root, info.ID)
	if blobErr == nil || uploadErr == nil {
		if blobErr != nil && existing.Size != info.Size {
			writeFailure(w, http.StatusConflict, "file_upload_conflict", "upload conflicts with stored state")
			return
		}
		ctx, err = u.Authorize(ctx, ref, true)
		if err != nil {
			u.Error(w, err)
			return
		}
		{
			path := dataPath(info.ID)
			if blobErr == nil {
				path = filepath.Join("blobs", info.ID)
			}
			err = errors.Join(touch(root, path, u.Now()), u.sync(root, filepath.Dir(path)))
		}
		if err == nil {
			err = u.Record(ctx, ref, purpose, false)
		}
		if err != nil {
			unavailableUpload(w)
			return
		}
		// With no acknowledged body offset, even a one-request worker
		// reconciles an existing upload or immutable blob before completion.
		w.WriteHeader(http.StatusCreated)
		return
	}
	if !errors.Is(uploadErr, os.ErrNotExist) {
		unavailableUpload(w)
		return
	}
	finish, err := u.Admit(ctx, ref)
	if err != nil {
		u.Error(w, err)
		return
	}
	created := false
	defer func() { finish(created) }()
	ctx, err = u.Authorize(ctx, ref, true)
	if err != nil {
		u.Error(w, err)
		return
	}
	if err := u.Record(ctx, ref, purpose, true); err != nil {
		u.Error(w, callbackFailure{err, false})
		return
	}
	if err := createUpload(root, info); err != nil {
		if errors.Is(err, os.ErrExist) {
			writeFailure(w, http.StatusConflict, "file_upload_conflict", "unindexed upload requires operator recovery")
		} else {
			unavailableUpload(w)
		}
		return
	}
	created = true
	now := u.Now()
	if err := errors.Join(root.Chtimes(dataPath(info.ID), now, now), root.Chtimes(dataPath(info.ID)+".info", now, now)); err != nil {
		unavailableUpload(w)
		return
	}
	if info.Size == 0 || r.Header.Get("Content-Type") == tusContent {
		u.write(w, r.WithContext(ctx), root, info, http.StatusCreated)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func createUpload(root *os.Root, info tus.FileInfo) error {
	path := dataPath(info.ID)
	f, err := root.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close(), remove(root, path+digestSuffix)); err != nil {
		return errors.Join(err, remove(root, path))
	}
	// Keep the predecessor's record shape for a queue handover. Readers
	// always resolve data beside the record on the current member's mount.
	info.Storage = map[string]string{
		"Type": "filestore", "Path": filepath.Join(root.Name(), path),
		"InfoPath": filepath.Join(root.Name(), path+".info"),
	}
	data, err := json.Marshal(info)
	if err == nil {
		err = writeRecord(root, path+".info", data)
	}
	if err != nil {
		if _, statErr := root.Lstat(path + ".info"); errors.Is(statErr, os.ErrNotExist) {
			err = errors.Join(err, remove(root, path))
		}
	}
	return err
}

func (u Uploads) write(w http.ResponseWriter, r *http.Request, root *os.Root, info tus.FileInfo, status int) {
	if r.ContentLength > info.Size-info.Offset {
		tooLarge(w)
		return
	}
	ctx := r.Context()
	finish := func(work func() error) error { return uploadFinalization(w, r, work) }
	end := info.Offset
	var err error
	if _, statErr := root.Lstat(dataPath(info.ID)); !errors.Is(statErr, os.ErrNotExist) || info.Offset != info.Size {
		end, err = appendUpload(ctx, root, info, r.Body, u.Now(), finish)
	} else {
		_, err = io.CopyN(io.Discard, r.Body, 1)
		if err == nil {
			err = errExcessUpload
		} else if err == io.EOF {
			err = nil
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, errExcessUpload):
			tooLarge(w)
		case ctx.Err() != nil || errors.Is(err, io.ErrUnexpectedEOF):
			writeFailure(w, http.StatusRequestTimeout, "file_upload_interrupted", "upload request interrupted")
		default:
			u.writeFailure(w, r, info, end, http.StatusServiceUnavailable, uploadStorageError{"upload_write", err})
		}
		return
	}
	if end == info.Size {
		ref := uploadRef(info)
		ctx, err = u.Authorize(ctx, ref, true)
		if err != nil {
			u.Error(w, err)
			return
		}
		var headers http.Header
		var commitErr error
		err := finish(func() error {
			fresh, err := u.publishUpload(ctx, root, ref)
			if err != nil {
				return err
			}
			authorized, authErr := u.Authorize(ctx, ref, true)
			commitErr = authErr
			if commitErr == nil {
				headers, commitErr = u.Commit(authorized, ref, info.MetaData["purpose"])
				if commitErr != nil {
					commitErr = callbackFailure{commitErr, true}
				}
			}
			if commitErr != nil {
				return commitErr
			}
			if !fresh {
				headers.Del(VerifiedUploadHeader)
			}
			if err := clearUpload(root, info.ID); err != nil {
				return uploadStorageError{"upload_cleanup", err}
			}
			return nil
		})
		if err != nil {
			if commitErr == nil {
				u.writeFailure(w, r, info, end, http.StatusInternalServerError, err)
			} else {
				u.Error(w, commitErr)
			}
			return
		}
		for key, values := range headers {
			w.Header()[key] = values
		}
	}
	w.Header().Set("Upload-Offset", strconv.FormatInt(end, 10))
	w.WriteHeader(status)
}

type uploadStorageError struct {
	operation string
	err       error
}

func (e uploadStorageError) Error() string { return e.err.Error() }
func (e uploadStorageError) Unwrap() error { return e.err }

func (u Uploads) writeFailure(w http.ResponseWriter, r *http.Request, info tus.FileInfo, end int64, status int, err error) {
	if u.ReportFailure != nil {
		operation := "upload_finalize"
		var failure uploadStorageError
		if errors.As(err, &failure) {
			operation = failure.operation
		}
		u.ReportFailure(r.Method, info.ID, operation, status, end, info.Size, err)
	}
	storageFailure(w, status)
}

func uploadFinalization(w http.ResponseWriter, r *http.Request, work func() error) error {
	const finalizing = "X-Myce-Upload-Finalizing"
	period, err := time.ParseDuration(r.Header.Get("X-Myce-Upload-Progress"))
	if r.Header.Get(finalizing) != "1" || err != nil || period <= 0 {
		return work()
	}
	// Match the existing one-second recovery probe's quarter-period floor.
	tick := time.NewTicker(max(period, 250*time.Millisecond))
	defer tick.Stop()
	result := make(chan error, 1)
	go func() { result <- work() }()
	canceled := r.Context().Done()
	for {
		select {
		case err := <-result:
			return err
		case <-canceled:
			tick.Stop()
			canceled = nil // Keep the digest lock until the operation joins.
		case <-tick.C:
			w.Header().Set(finalizing, "1")
			w.WriteHeader(http.StatusProcessing)
			w.Header().Del(finalizing)
		}
	}
}

func invalidUpload(w http.ResponseWriter) {
	writeFailure(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
}

func unavailableUpload(w http.ResponseWriter) { storageFailure(w, http.StatusServiceUnavailable) }

func storageFailure(w http.ResponseWriter, status int) {
	writeFailure(w, status, "file_upload_unavailable", "upload storage unavailable")
}

func interruptedUpload(w http.ResponseWriter) {
	writeFailure(w, http.StatusRequestTimeout, "file_upload_interrupted", "upload request interrupted")
}

func (u Uploads) sync(root *os.Root, dir string) error {
	if u.SyncDirectory != nil {
		return u.SyncDirectory(filepath.Join(u.Store.Dir, dir))
	}
	return syncDir(root, dir)
}

type callbackFailure struct {
	cause error
	final bool
}

func (f callbackFailure) Error() string { return f.cause.Error() }
func (f callbackFailure) Unwrap() error { return f.cause }
func UploadCallbackFailure(err error) (final, callback bool) {
	var failure callbackFailure
	callback = errors.As(err, &failure)
	return failure.final, callback
}

func tooLarge(w http.ResponseWriter) {
	writeFailure(w, http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size")
}

func writeFailure(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Myce-Error-Code", code)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "error": message})
}

// ReadUpload observes an existing resumable upload without opening its payload
// for a writer. Size and offset keep the predecessor's TUS representation.
func (s Store) ReadUpload(ctx context.Context, hash string) (tus.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return tus.FileInfo{}, err
	}
	if err := (Ref{SHA256: hash}).Validate(); err != nil {
		return tus.FileInfo{}, err
	}
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return tus.FileInfo{}, err
	}
	defer root.Close()
	info, err := readUploadInfo(root, hash)
	if errors.Is(err, os.ErrNotExist) {
		return info, tus.ErrNotFound
	}
	return info, err
}
