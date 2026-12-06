package bytestore

import (
	"bytes"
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
	BlobPath   = "/api/files/blobs/"
	tusVersion = "1.0.0"
	tusContent = "application/offset+octet-stream"
	// VerifiedUploadHeader names the digest a final PATCH placed in the store.
	VerifiedUploadHeader = "X-Myce-Verified-Upload"
	finalizingHeader     = "X-Myce-Upload-Finalizing"
	digestSuffix         = ".sha256"
	digestMagic          = "myce upload sha256 v1\n"
)

// Uploads serves resumable uploads with the tus 1.0 core protocol, keyed by
// the digest the client declares. Bytes become a blob only when they match.
type Uploads struct {
	Store *Store
	Locks tus.Locker
	// Authorize refuses a request that may not write this file now.
	Authorize func(*http.Request, Ref) error
	// Admit refuses a new upload the store has no room for.
	Admit func(*http.Request, Ref) error
	// Placed runs once verified bytes are stored and returns response headers.
	Placed func(r *http.Request, ref Ref, fresh bool) (http.Header, error)
	Error  func(http.ResponseWriter, error)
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
	var declared tus.FileInfo
	switch {
	case hash == "" && r.Method == http.MethodPost:
		var err error
		if declared, err = declaredUpload(r); err != nil {
			failure(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
			return
		}
		hash = declared.ID
	case !validHash(hash):
		failure(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	case r.Method != http.MethodHead && r.Method != http.MethodPatch:
		failure(w, http.StatusMethodNotAllowed, "file_upload_method_unsupported", "upload method is not supported")
		return
	}
	if r.Method != http.MethodHead {
		ctx, unlock, ok := u.lock(w, r, hash)
		if !ok {
			return
		}
		defer unlock()
		r = r.WithContext(ctx)
	}
	if r.Method == http.MethodPost {
		u.create(w, r, declared)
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
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("Upload-Offset", strconv.FormatInt(info.Offset, 10))
		h.Set("Upload-Length", strconv.FormatInt(info.Size, 10))
		h.Set("Upload-Metadata", tus.SerializeMetadataHeader(info.MetaData))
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

// lock holds the digest's upload lock. A release request from another holder
// cancels the request; a body read already blocked on a silent sender is cut
// before the lock is given up.
func (u Uploads) lock(w http.ResponseWriter, r *http.Request, hash string) (context.Context, func(), bool) {
	lock, err := u.Locks.NewLock(hash)
	if err != nil {
		unavailable(w)
		return nil, nil, false
	}
	ctx, cancel := context.WithCancel(r.Context())
	if err := lock.Lock(ctx, cancel); err != nil {
		cancel()
		if errors.Is(err, tus.ErrLockTimeout) || ctx.Err() != nil {
			failure(w, http.StatusLocked, "file_upload_locked", "upload session is locked")
		} else {
			unavailable(w)
		}
		return nil, nil, false
	}
	cut := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(cut)
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	})
	return ctx, func() {
		if !stop() {
			<-cut
		}
		_ = lock.Unlock()
		cancel()
	}, true
}

func declaredUpload(r *http.Request) (tus.FileInfo, error) {
	size, err := strconv.ParseInt(r.Header.Get("Upload-Length"), 10, 64)
	if err != nil || r.Header.Get("Upload-Defer-Length") != "" || r.Header.Get("Upload-Concat") != "" {
		return tus.FileInfo{}, errors.New("invalid upload length")
	}
	meta := map[string]string{}
	for _, pair := range strings.Split(r.Header.Get("Upload-Metadata"), ",") {
		if key, encoded, ok := strings.Cut(strings.TrimSpace(pair), " "); ok {
			value, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				return tus.FileInfo{}, err
			}
			meta[key] = string(value)
		}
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
		// Already stored: refresh the window and send no offset, so the
		// client confirms the blob before it relies on it.
		if err := u.Store.Touch(ref.SHA256); err != nil {
			unavailable(w)
			return
		}
		u.placed(w, r, ref, false, "", http.StatusCreated)
		return
	}
	switch existing, err := u.Store.readUpload(info.ID); {
	case err == nil && existing.Size != info.Size:
		failure(w, http.StatusConflict, "file_upload_conflict", "upload conflicts with stored state")
		return
	case err == nil:
		w.WriteHeader(http.StatusCreated)
		return
	case !errors.Is(err, os.ErrNotExist):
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

func (u Uploads) placed(w http.ResponseWriter, r *http.Request, ref Ref, fresh bool, offset string, status int) {
	headers, err := u.Placed(r, ref, fresh)
	if err != nil {
		u.Error(w, err)
		return
	}
	if !fresh {
		headers.Del(VerifiedUploadHeader)
	}
	maps.Copy(w.Header(), headers)
	if offset != "" {
		w.Header().Set("Upload-Offset", offset)
	}
	w.WriteHeader(status)
}

var (
	errExcessUpload      = errors.New("upload exceeds declared length")
	errUploadInterrupted = errors.New("upload request interrupted")
)

// requestBody tags errors from the request itself; a failed write or sync
// may wrap the same underlying error.
type requestBody struct{ reader }

func (r requestBody) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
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
	end, digest, err := u.Store.appendUpload(r.Context(), info, r.Body)
	switch {
	case errors.Is(err, errExcessUpload):
		failure(w, http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size")
		return
	case errors.Is(err, errUploadInterrupted):
		interrupted(w)
		return
	case err != nil:
		unavailable(w)
		return
	}
	offset := strconv.FormatInt(end, 10)
	if end < info.Size {
		w.Header().Set("Upload-Offset", offset)
		w.WriteHeader(status)
		return
	}
	ref, fresh := uploadRef(info), false
	err = finalize(w, r, func() (err error) {
		switch {
		case digest == "":
			err = u.Store.verifyUpload(r.Context(), ref)
		case digest != ref.SHA256:
			err = ErrIntegrity
		}
		if errors.Is(err, ErrIntegrity) {
			u.Store.clearUpload(ref.SHA256)
		}
		if err == nil {
			fresh, err = u.Store.placeUpload(ref)
		}
		return err
	})
	switch {
	case errors.Is(err, ErrIntegrity):
		failure(w, http.StatusBadRequest, "file_upload_integrity", "uploaded bytes do not match the declared SHA-256 and size")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		interrupted(w)
	case err != nil:
		unavailable(w)
	default:
		u.placed(w, r, ref, fresh, offset, status)
	}
}

// finalize sends 102 responses, when the client asked for them, while a
// large final upload is verified and placed, so its idle check sees progress.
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

func interrupted(w http.ResponseWriter) {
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

// Blobs serves stored files by digest. GET supports ranges so a reader that
// holds a prefix resumes; the ETag is the digest. HEAD confirms the exact bytes
// are stored and restarts their window. metadata answers with the FileRef.
func (s *Store) ServeBlob(w http.ResponseWriter, r *http.Request, hash string, metadata bool,
	gone func(string) bool, head func(*http.Request, Ref) error, respond func(http.ResponseWriter, error)) {
	if !validHash(hash) {
		http.Error(w, "invalid file", http.StatusBadRequest)
		return
	}
	f, err := s.OpenAny(hash)
	if errors.Is(err, os.ErrNotExist) {
		if gone(hash) {
			failure(w, http.StatusGone, "result_expired", "stored job files expired after the retention window")
		} else {
			http.NotFound(w, r)
		}
		return
	}
	var st os.FileInfo
	if err == nil {
		defer f.Close()
		st, err = f.Stat()
	}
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
		if err := head(r, ref); err != nil {
			respond(w, err)
			return
		}
		if err := s.Touch(hash); err != nil {
			failure(w, http.StatusServiceUnavailable, "file_blob_unavailable", "queue blob read failed")
			return
		}
	}
	w.Header().Set("ETag", `"`+hash+`"`)
	w.Header().Set("Cache-Control", "private, immutable")
	http.ServeContent(w, r, hash, time.Time{}, f)
}

// The upload record on disk: tus's FileInfo beside the bytes, as earlier
// releases wrote it, and an optional digest record of the bytes so far.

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
		hash, ok := strings.CutSuffix(entry.Name(), ".info")
		record, err := entry.Info()
		if !ok || !validHash(hash) || err != nil {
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

// readUpload reads the record and the bytes accepted so far.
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
		// Placed, then stopped before the record was cleared.
		if st, err = os.Lstat(s.BlobPath(hash)); err == nil && st.Size() != info.Size {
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
	// The previous release reads the same record after a handover.
	info.Storage = map[string]string{"Type": "filestore", "Path": path, "InfoPath": path + ".info"}
	record, err := json.Marshal(info)
	if err == nil {
		err = s.writeUploadRecord(info.ID+".info", record, true)
	}
	if now := s.Now(); err == nil {
		err = errors.Join(os.Chtimes(path, now, now), os.Chtimes(path+".info", now, now))
	}
	if err = errors.Join(err, f.Sync(), f.Close(), s.sync("uploads")); err != nil {
		_ = os.Remove(path)
		_ = os.Remove(path + ".info")
	}
	return err
}

func (s *Store) writeUploadRecord(name string, data []byte, durable bool) error {
	root, err := os.OpenRoot(filepath.Join(s.Root, "uploads"))
	if err != nil {
		return err
	}
	defer root.Close()
	return writeRecord(root, name, data, 0600, durable)
}

// appendUpload adds bytes at the accepted offset. It returns the digest when
// the upload is complete and every byte was hashed. A cut keeps its prefix.
func (s *Store) appendUpload(ctx context.Context, info tus.FileInfo, body io.Reader) (int64, string, error) {
	src := requestBody{reader{context.WithValue(ctx, progressKey{}, nil), body}}
	path := s.uploadPath(info.ID)
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) && info.Offset == info.Size {
		// Placed, then stopped before the record was cleared (readUpload
		// checked the blob's size).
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
	// Without a record vouching for the whole prefix, verify once at
	// placement rather than rereading a growing prefix on every PATCH.
	at, h := loadDigest(path, f)
	var dst io.Writer = io.NewOffsetWriter(f, info.Offset)
	if at == info.Offset {
		dst = io.MultiWriter(dst, h)
	}
	remaining := info.Size - info.Offset
	n, copyErr := io.Copy(dst, io.LimitReader(src, remaining))
	if copyErr == nil && n == remaining {
		if _, err := io.ReadFull(src, make([]byte, 1)); err == nil {
			return info.Offset, "", cmp.Or(f.Truncate(info.Offset), errExcessUpload)
		} else if err != io.EOF {
			copyErr = err
		}
	}
	end, now := info.Offset+n, s.Now()
	if err := errors.Join(f.Sync(), os.Chtimes(path, now, now), os.Chtimes(path+".info", now, now)); err != nil {
		return info.Offset, "", err
	}
	if at != info.Offset {
		return end, "", copyErr
	}
	s.saveDigest(info.ID, h, end)
	if end == info.Size {
		return end, hex.EncodeToString(h.Sum(nil)), copyErr
	}
	return end, "", copyErr
}

func (s *Store) verifyUpload(ctx context.Context, ref Ref) error {
	root, err := os.OpenRoot(filepath.Join(s.Root, "uploads"))
	if err != nil {
		return err
	}
	defer root.Close()
	return verifyAt(ctx, root, ref.SHA256, ref)
}

// loadDigest trusts a digest record only when it was written after the last
// change to the upload's bytes.
func loadDigest(path string, data *os.File) (int64, hash.Hash) {
	h := sha256.New()
	record, err := os.Lstat(path + digestSuffix)
	written, statErr := data.Stat()
	if err != nil || statErr != nil || !record.Mode().IsRegular() {
		return 0, h
	}
	_, changed, ok1 := stat(written)
	_, recorded, ok2 := stat(record)
	if !ok1 || !ok2 || !changed.time().Before(recorded.time()) {
		return 0, h
	}
	b, err := os.ReadFile(path + digestSuffix)
	start := len(digestMagic)
	if err != nil || len(b) < start+8+sha256.Size || len(b) > 512 || string(b[:start]) != digestMagic {
		return 0, h
	}
	body := b[:len(b)-sha256.Size]
	end := int64(binary.BigEndian.Uint64(body[start:]))
	if sum := sha256.Sum256(body); !bytes.Equal(sum[:], b[len(body):]) || end < 0 ||
		h.(encoding.BinaryUnmarshaler).UnmarshalBinary(body[start+8:]) != nil {
		return 0, sha256.New()
	}
	return end, h
}

func (s *Store) saveDigest(hash string, h hash.Hash, size int64) {
	state, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return
	}
	record := append(binary.BigEndian.AppendUint64([]byte(digestMagic), uint64(size)), state...)
	sum := sha256.Sum256(record)
	// Losing this record on a crash costs one rehash of the prefix.
	if s.writeUploadRecord(hash+digestSuffix, append(record, sum[:]...), false) != nil {
		_ = os.Remove(s.uploadPath(hash) + digestSuffix)
	}
}

// placeUpload moves verified bytes to their blob name; fresh is false when
// the blob was already there. The caller holds the digest's upload lock.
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
	if err := errors.Join(s.Touch(ref.SHA256), s.sync("blobs")); err != nil {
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
	_ = s.sync("uploads")
}
