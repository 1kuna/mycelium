package filestore

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	tus "github.com/tus/tusd/v2/pkg/handler"
)

const (
	UploadPath = "/api/files/uploads/"
	tusVersion = "1.0.0"
	tusContent = "application/offset+octet-stream"
	// VerifiedUploadHeader names the digest a final PATCH placed in the store.
	VerifiedUploadHeader = "X-Myce-Verified-Upload"
	finalizingHeader     = "X-Myce-Upload-Finalizing"
	digestSuffix         = ".sha256"
	digestMagic          = "myce upload sha256 v1\n"
)

// Uploads serves resumable uploads with the tus 1.0 core protocol, keyed by
// the digest the client declares. Bytes become a blob only when they match it.
type Uploads struct {
	Store *Store
	Locks tus.Locker
	// Authorize refuses a request that may not write this file now.
	Authorize func(*http.Request, Ref) error
	// Admit refuses a new upload the store has no room for.
	Admit func(*http.Request, Ref) error
	// Placed runs after verified bytes reach the store and returns headers
	// for the response.
	Placed       func(*http.Request, Ref, bool) (http.Header, error)
	Error        func(http.ResponseWriter, error)
	ObserveWrite func(Ref, string) func(int64)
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
		failure(w, http.StatusPreconditionFailed, "file_upload_version_unsupported", "missing or unsupported Tus-Resumable version")
		return
	}
	hash := strings.TrimPrefix(r.URL.Path, UploadPath)
	var info tus.FileInfo
	switch {
	case hash == "" && r.Method == http.MethodPost:
		var err error
		if info, err = declaredUpload(r); err != nil {
			failure(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
			return
		}
		hash = info.ID
	case (Ref{SHA256: hash}).Validate() != nil:
		failure(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	case r.Method != http.MethodHead && r.Method != http.MethodPatch:
		failure(w, http.StatusMethodNotAllowed, "file_upload_method_unsupported", "upload method is not supported")
		return
	}
	if r.Method != http.MethodHead {
		lock, err := u.Locks.NewLock(hash)
		if err != nil {
			unavailable(w)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		if err := lock.Lock(ctx, cancel); err != nil {
			if errors.Is(err, tus.ErrLockTimeout) || ctx.Err() != nil {
				failure(w, http.StatusLocked, "file_upload_locked", "upload session is locked")
			} else {
				unavailable(w)
			}
			return
		}
		defer lock.Unlock()
		// A release request cancels ctx, but cancellation can't wake a body
		// read already blocked on a silent sender. Cut that read, and give up
		// the lock only after the cut has run.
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
		r = r.WithContext(ctx)
	}
	if r.Method == http.MethodPost {
		u.create(w, r, info)
		return
	}
	info, err := u.Store.readUpload(hash)
	if errors.Is(err, os.ErrNotExist) {
		failure(w, http.StatusNotFound, "file_upload_not_found", "upload session not found; check the verified blob before resuming")
		return
	}
	if err != nil {
		failure(w, http.StatusInternalServerError, "file_upload_unavailable", "upload storage unavailable")
		return
	}
	if err := u.Authorize(r, uploadRef(info)); err != nil {
		u.Error(w, err)
		return
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Upload-Offset", strconv.FormatInt(info.Offset, 10))
		w.Header().Set("Upload-Length", strconv.FormatInt(info.Size, 10))
		w.Header().Set("Upload-Metadata", tus.SerializeMetadataHeader(info.MetaData))
		w.WriteHeader(http.StatusOK)
		return
	}
	offset, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
	if r.Header.Get("Content-Type") != tusContent || err != nil || offset < 0 {
		failure(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	}
	if offset != info.Offset {
		failure(w, http.StatusConflict, "file_upload_offset_mismatch", "upload offset does not match accepted progress")
		return
	}
	u.write(w, r, info, http.StatusNoContent)
}

func declaredUpload(r *http.Request) (tus.FileInfo, error) {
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

func uploadRef(info tus.FileInfo) Ref { return Ref{SHA256: info.ID, SizeBytes: info.Size} }

func (u Uploads) create(w http.ResponseWriter, r *http.Request, info tus.FileInfo) {
	ref := uploadRef(info)
	if err := u.Authorize(r, ref); err != nil {
		u.Error(w, err)
		return
	}
	w.Header().Set("Location", UploadPath+info.ID)
	if u.Store.Has(ref) == nil {
		// The bytes are already here: refresh their window and tell the
		// client nothing about offsets, so it confirms the blob before use.
		if err := u.Store.Touch(ref.SHA256); err != nil {
			unavailable(w)
			return
		}
		headers, err := u.Placed(r, ref, false)
		if err != nil {
			u.Error(w, err)
			return
		}
		maps.Copy(w.Header(), headers)
		w.WriteHeader(http.StatusCreated)
		return
	}
	if existing, err := u.Store.readUpload(info.ID); err == nil {
		if existing.Size != info.Size {
			failure(w, http.StatusConflict, "file_upload_conflict", "upload conflicts with stored state")
			return
		}
		w.WriteHeader(http.StatusCreated)
		return
	} else if !errors.Is(err, os.ErrNotExist) {
		unavailable(w)
		return
	}
	if err := u.Admit(r, ref); err != nil {
		u.Error(w, err)
		return
	}
	if err := u.Store.createUpload(info); err != nil {
		unavailable(w)
		return
	}
	if info.Size == 0 || r.Header.Get("Content-Type") == tusContent {
		u.write(w, r, info, http.StatusCreated)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

var errExcessUpload = errors.New("upload exceeds declared length")
var errUploadInterrupted = errors.New("upload request interrupted")

// Tag errors at the request reader. A failed write, sync or other storage
// operation may return the same underlying error as the request body.
type uploadRequestBody struct{ contextReader }

func (r uploadRequestBody) Read(p []byte) (int, error) {
	n, err := r.contextReader.Read(p)
	if err != nil && err != io.EOF {
		err = errors.Join(errUploadInterrupted, err)
	}
	return n, err
}

func (u Uploads) write(w http.ResponseWriter, r *http.Request, info tus.FileInfo, status int) {
	if r.ContentLength > info.Size-info.Offset {
		failure(w, http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size")
		return
	}
	body := io.Reader(r.Body)
	var measured *countedReader
	var finish func(int64)
	if u.ObserveWrite != nil {
		finish = u.ObserveWrite(uploadRef(info), info.MetaData["purpose"])
		measured = &countedReader{Reader: body}
		body = measured
	}
	end, digest, err := u.Store.appendUpload(r.Context(), info, body)
	if finish != nil {
		finish(measured.n)
	}
	switch {
	case errors.Is(err, errExcessUpload):
		failure(w, http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size")
		return
	case errors.Is(err, errUploadInterrupted):
		interruptedUpload(w)
		return
	case err != nil:
		unavailable(w)
		return
	}
	if end == info.Size {
		ref := uploadRef(info)
		var fresh bool
		err := finalize(w, r, func() error {
			var verifyErr error
			if digest == "" {
				verifyErr = u.Store.verifyUpload(r.Context(), ref)
			} else if digest != ref.SHA256 {
				verifyErr = ErrIntegrity
			}
			if errors.Is(verifyErr, ErrIntegrity) {
				u.Store.clearUpload(ref.SHA256)
			}
			if verifyErr != nil {
				return verifyErr
			}
			var err error
			fresh, err = u.Store.placeUpload(ref)
			return err
		})
		switch {
		case errors.Is(err, ErrIntegrity):
			failure(w, http.StatusBadRequest, "file_upload_integrity", "uploaded bytes do not match the declared SHA-256 and size")
			return
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			interruptedUpload(w)
			return
		case err != nil:
			unavailable(w)
			return
		}
		headers, err := u.Placed(r, ref, fresh)
		if err != nil {
			u.Error(w, err)
			return
		}
		if !fresh {
			headers.Del(VerifiedUploadHeader)
		}
		maps.Copy(w.Header(), headers)
	}
	w.Header().Set("Upload-Offset", strconv.FormatInt(end, 10))
	w.WriteHeader(status)
}

// finalize keeps a client that asked for it informed with 102 responses while
// placing a large final upload, so its idle check sees a live server.
func finalize(w http.ResponseWriter, r *http.Request, work func() error) error {
	period, err := time.ParseDuration(r.Header.Get("X-Myce-Upload-Progress"))
	if r.Header.Get(finalizingHeader) != "1" || err != nil || period <= 0 {
		return work()
	}
	tick := time.NewTicker(max(period, 250*time.Millisecond))
	defer tick.Stop()
	result := make(chan error, 1)
	go func() { result <- work() }()
	for {
		select {
		case err := <-result:
			return err
		case <-tick.C:
			w.Header().Set(finalizingHeader, "1")
			w.WriteHeader(http.StatusProcessing)
			w.Header().Del(finalizingHeader)
		}
	}
}

func interruptedUpload(w http.ResponseWriter) {
	failure(w, http.StatusRequestTimeout, "file_upload_interrupted", "upload request interrupted")
}

func unavailable(w http.ResponseWriter) {
	failure(w, http.StatusServiceUnavailable, "file_upload_unavailable", "upload storage unavailable")
}

func failure(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Myce-Error-Code", code)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "error": message})
}

func (s *Store) uploadPath(hash string) string { return filepath.Join(s.Root, "uploads", hash) }

// Upload is one unfinished upload as the sweep sees it.
type Upload struct {
	Hash         string
	Size, Offset int64
	Modified     time.Time
}

func (s *Store) uploads() ([]Upload, error) {
	entries, err := os.ReadDir(filepath.Join(s.Root, "uploads"))
	if err != nil {
		return nil, err
	}
	var out []Upload
	for _, entry := range entries {
		hash, found := strings.CutSuffix(entry.Name(), ".info")
		if !found || (Ref{SHA256: hash}).Validate() != nil {
			continue
		}
		record, err := entry.Info()
		if err != nil {
			continue
		}
		u := Upload{Hash: hash, Modified: record.ModTime()}
		if info, err := s.readUpload(hash); err == nil {
			u.Size, u.Offset = info.Size, info.Offset
		}
		if data, err := os.Stat(s.uploadPath(hash)); err == nil && data.ModTime().After(u.Modified) {
			u.Modified = data.ModTime()
		}
		out = append(out, u)
	}
	return out, nil
}

// readUpload reads the tus record and the bytes accepted so far.
func (s *Store) readUpload(hash string) (tus.FileInfo, error) {
	data, err := os.ReadFile(s.uploadPath(hash) + ".info")
	if err != nil {
		return tus.FileInfo{}, err
	}
	var info tus.FileInfo
	if err := json.Unmarshal(data, &info); err != nil || info.ID != hash || info.MetaData["sha256"] != hash || info.Size < 0 || info.SizeIsDeferred {
		return tus.FileInfo{}, errors.Join(ErrIntegrity, err)
	}
	st, err := os.Lstat(s.uploadPath(hash))
	if errors.Is(err, os.ErrNotExist) {
		// A crash between placing the blob and clearing the record.
		st, err = os.Lstat(s.BlobPath(hash))
		if err == nil && st.Size() != info.Size {
			return tus.FileInfo{}, ErrIntegrity
		}
	}
	if err != nil {
		return tus.FileInfo{}, err
	}
	if !st.Mode().IsRegular() || st.Size() > info.Size {
		return tus.FileInfo{}, ErrIntegrity
	}
	info.Offset = st.Size()
	return info, nil
}

func (s *Store) createUpload(info tus.FileInfo) error {
	path := s.uploadPath(info.ID)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_ = os.Remove(path + digestSuffix)
	// The previous release reads the same record shape after a handover.
	info.Storage = map[string]string{"Type": "filestore", "Path": path, "InfoPath": path + ".info"}
	record, err := json.Marshal(info)
	if err == nil {
		err = writeRecord(path+".info", record, true)
	}
	now := s.Now()
	if err == nil {
		err = errors.Join(os.Chtimes(path, now, now), os.Chtimes(path+".info", now, now))
	}
	if err = errors.Join(err, f.Sync(), f.Close(), s.syncDir("uploads")); err != nil {
		_ = os.Remove(path)
		_ = os.Remove(path + ".info")
	}
	return err
}

func writeRecord(path string, data []byte, durable bool) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".record-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil && durable {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// appendUpload adds bytes at the accepted offset and returns the digest if the
// upload is complete and every byte was hashed. A cut request keeps its prefix.
func (s *Store) appendUpload(ctx context.Context, info tus.FileInfo, body io.Reader) (int64, string, error) {
	// Network reads are independent of stored-byte progress.
	src := uploadRequestBody{contextReader{context.WithValue(ctx, progressKey{}, nil), body}}
	path := s.uploadPath(info.ID)
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) && info.Offset == info.Size {
		// placeUpload renamed the verified bytes to their blob and stopped
		// before clearing the record (readUpload checked the blob's size).
		if _, err := io.ReadFull(src, make([]byte, 1)); err != io.EOF {
			return info.Offset, "", cmp.Or(err, errExcessUpload)
		}
		return info.Offset, info.ID, nil
	}
	if err != nil {
		return info.Offset, "", err
	}
	defer f.Close()
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() || st.Size() != info.Offset {
		return info.Offset, "", errors.Join(ErrIntegrity, err)
	}
	at, h := loadDigest(path, f)
	var dst io.Writer = io.NewOffsetWriter(f, info.Offset)
	// When the prior hash cannot vouch for the entire prefix, verify once
	// at placement. Rehashing here would reread a growing prefix per PATCH
	// on filesystems that give the upload and its record the same ctime.
	if at == info.Offset {
		dst = io.MultiWriter(dst, h)
	}
	remaining := info.Size - info.Offset
	n, copyErr := io.Copy(dst, io.LimitReader(src, remaining))
	if copyErr == nil && n == remaining {
		var extra [1]byte
		if _, err := io.ReadFull(src, extra[:]); err == nil {
			return info.Offset, "", cmp.Or(f.Truncate(info.Offset), errExcessUpload)
		} else if err != io.EOF {
			copyErr = err
		}
	}
	end := info.Offset + n
	now := s.Now()
	if err := errors.Join(f.Sync(), os.Chtimes(path, now, now), os.Chtimes(path+".info", now, now)); err != nil {
		return info.Offset, "", err
	}
	if at == info.Offset {
		saveDigest(path, h, end)
		if end == info.Size {
			return end, hex.EncodeToString(h.Sum(nil)), copyErr
		}
	}
	return end, "", copyErr
}

func (s *Store) verifyUpload(ctx context.Context, ref Ref) error {
	root, err := os.OpenRoot(s.Root)
	if err != nil {
		return err
	}
	defer root.Close()
	f, err := OpenRegular(root, filepath.Join("uploads", ref.SHA256))
	if err != nil {
		return err
	}
	defer f.Close()
	actual, err := Copy(ctx, io.Discard, f, ref.SizeBytes)
	if err == nil && actual != ref {
		return ErrIntegrity
	}
	return err
}

// Trust a digest record only when it was written after the last change to
// the upload bytes.
func loadDigest(path string, data *os.File) (int64, hash.Hash) {
	h := sha256.New()
	record, err := os.Lstat(path + digestSuffix)
	if err != nil || !record.Mode().IsRegular() {
		return 0, h
	}
	before, err := data.Stat()
	if err != nil {
		return 0, h
	}
	lastWrite, known := changeTime(before)
	recorded, stamped := changeTime(record)
	if !known || !stamped || !lastWrite.Before(recorded) {
		return 0, h
	}
	b, err := os.ReadFile(path + digestSuffix)
	start := len(digestMagic)
	if err != nil || len(b) < start+8+sha256.Size || len(b) > 512 || string(b[:start]) != digestMagic {
		return 0, h
	}
	serialized := b[:len(b)-sha256.Size]
	end := int64(binary.BigEndian.Uint64(serialized[start:]))
	if sha256.Sum256(serialized) != [sha256.Size]byte(b[len(serialized):]) || end < 0 {
		return 0, h
	}
	if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(serialized[start+8:]); err != nil {
		return 0, sha256.New()
	}
	return end, h
}

func saveDigest(path string, h hash.Hash, size int64) {
	encoded, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return
	}
	record := binary.BigEndian.AppendUint64([]byte(digestMagic), uint64(size))
	record = append(record, encoded...)
	checksum := sha256.Sum256(record)
	// Losing this record on a crash costs one rehash of the prefix.
	if writeRecord(path+digestSuffix, append(record, checksum[:]...), false) != nil {
		_ = os.Remove(path + digestSuffix)
	}
}

// placeUpload moves verified upload bytes to their blob name. fresh is false
// when the blob was already there. The caller holds the digest lock, and any
// bytes already under the name are these same bytes.
func (s *Store) placeUpload(ref Ref) (fresh bool, err error) {
	dest := s.BlobPath(ref.SHA256)
	if _, err = os.Lstat(dest); errors.Is(err, os.ErrNotExist) {
		if err = os.Rename(s.uploadPath(ref.SHA256), dest); err != nil {
			return false, err
		}
		fresh = true
	} else if err != nil {
		return false, err
	}
	if err := errors.Join(s.Touch(ref.SHA256), s.syncDir("blobs")); err != nil {
		return false, err
	}
	s.clearUpload(ref.SHA256)
	return fresh, nil
}

func (s *Store) clearUpload(hash string) {
	path := s.uploadPath(hash)
	for _, name := range []string{path, path + ".info", path + digestSuffix} {
		_ = os.Remove(name)
	}
	_ = s.syncDir("uploads")
}
