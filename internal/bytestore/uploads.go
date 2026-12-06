package bytestore

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"net/http"
	"os"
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
	// VerifiedUploadHeader names the digest a request placed in the store.
	VerifiedUploadHeader = "X-Myce-Verified-Upload"
	finalizingHeader     = "X-Myce-Upload-Finalizing"
	digestSuffix         = ".sha256"
	digestMagic          = "myce upload sha256 v1\n"
)

// reply is one refusal of the file routes, as JSON with its code also in a
// header, because HEAD has no body.
type reply struct {
	status        int
	code, message string
}

var (
	replyInvalid     = reply{http.StatusBadRequest, "file_upload_invalid", "invalid upload request"}
	replyVersion     = reply{http.StatusPreconditionFailed, "file_upload_version_unsupported", "missing or unsupported Tus-Resumable version"}
	replyMethod      = reply{http.StatusMethodNotAllowed, "file_upload_method_unsupported", "upload method is not supported"}
	replyLocked      = reply{http.StatusLocked, "file_upload_locked", "upload session is locked"}
	replyMissing     = reply{http.StatusNotFound, "file_upload_not_found", "upload session not found; check the verified blob before resuming"}
	replyBroken      = reply{http.StatusInternalServerError, "file_upload_unavailable", "upload storage unavailable"}
	replyUnavailable = reply{http.StatusServiceUnavailable, "file_upload_unavailable", "upload storage unavailable"}
	replyOffset      = reply{http.StatusConflict, "file_upload_offset_mismatch", "upload offset does not match accepted progress"}
	replyConflict    = reply{http.StatusConflict, "file_upload_conflict", "upload conflicts with stored state"}
	replyTooLarge    = reply{http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size"}
	replyMismatch    = reply{http.StatusBadRequest, "file_upload_integrity", "uploaded bytes do not match the declared SHA-256 and size"}
	replyCut         = reply{http.StatusRequestTimeout, "file_upload_interrupted", "upload request interrupted"}
	replyBlobFailed  = reply{http.StatusServiceUnavailable, "file_blob_unavailable", "queue blob read failed"}
	replyExpired     = reply{http.StatusGone, "result_expired", "stored job files expired after the retention window"}
)

func (e reply) send(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Myce-Error-Code", e.code)
	w.WriteHeader(e.status)
	json.NewEncoder(w).Encode(map[string]string{"code": e.code, "error": e.message})
}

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
		replyVersion.send(w)
		return
	}
	digest := strings.TrimPrefix(r.URL.Path, UploadPath)
	var declared tus.FileInfo
	if digest == "" && r.Method == http.MethodPost {
		var err error
		if declared, err = declaredUpload(r); err != nil {
			replyInvalid.send(w)
			return
		}
		digest = declared.ID
	} else if !validHash(digest) {
		replyInvalid.send(w)
		return
	} else if r.Method != http.MethodHead && r.Method != http.MethodPatch {
		replyMethod.send(w)
		return
	}
	if r.Method != http.MethodHead {
		ctx, unlock, ok := u.hold(w, r, digest)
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
	info, err := u.Store.readUpload(digest)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			replyMissing.send(w)
		} else {
			replyBroken.send(w)
		}
		return
	}
	if err := u.Authorize(r, Ref{info.ID, info.Size}); err != nil {
		u.Error(w, err)
		return
	}
	if r.Method == http.MethodHead {
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("Upload-Offset", fmt.Sprint(info.Offset))
		h.Set("Upload-Length", fmt.Sprint(info.Size))
		h.Set("Upload-Metadata", tus.SerializeMetadataHeader(info.MetaData))
		w.WriteHeader(http.StatusOK)
		return
	}
	at, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
	switch {
	case err != nil || at < 0 || r.Header.Get("Content-Type") != tusContent:
		replyInvalid.send(w)
	case at != info.Offset:
		replyOffset.send(w)
	default:
		u.write(w, r, info, http.StatusNoContent)
	}
}

// hold takes the digest's upload lock for this request. Another request may
// ask for the lock; that cancels this one, and a body read blocked on a
// silent sender is cut before the lock is given up.
func (u Uploads) hold(w http.ResponseWriter, r *http.Request, digest string) (context.Context, func(), bool) {
	lock, err := u.Locks.NewLock(digest)
	if err != nil {
		replyUnavailable.send(w)
		return nil, nil, false
	}
	ctx, release := context.WithCancel(r.Context())
	if err := lock.Lock(ctx, release); err != nil {
		busy := errors.Is(err, tus.ErrLockTimeout) || ctx.Err() != nil
		release()
		if busy {
			replyLocked.send(w)
		} else {
			replyUnavailable.send(w)
		}
		return nil, nil, false
	}
	cut := make(chan struct{})
	pending := context.AfterFunc(ctx, func() {
		http.NewResponseController(w).SetReadDeadline(time.Now())
		close(cut)
	})
	return ctx, func() {
		if !pending() {
			<-cut
		}
		lock.Unlock()
		release()
	}, true
}

func declaredUpload(r *http.Request) (tus.FileInfo, error) {
	if r.Header.Get("Upload-Defer-Length") != "" || r.Header.Get("Upload-Concat") != "" {
		return tus.FileInfo{}, errors.New("unsupported upload extension")
	}
	size, err := strconv.ParseInt(r.Header.Get("Upload-Length"), 10, 64)
	if err != nil {
		return tus.FileInfo{}, err
	}
	meta, err := UploadMetadata(r.Header.Get("Upload-Metadata"))
	if err != nil {
		return tus.FileInfo{}, err
	}
	info := tus.FileInfo{ID: meta["sha256"], Size: size, MetaData: meta}
	return info, Ref{info.ID, info.Size}.Validate()
}

// UploadMetadata decodes a tus Upload-Metadata header. It returns the pairs
// it could decode with the first error.
func UploadMetadata(header string) (map[string]string, error) {
	meta := map[string]string{}
	var first error
	for _, field := range strings.Split(header, ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(field), " ")
		if !ok {
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(value)
		if err != nil {
			first = cmp.Or(first, err)
			continue
		}
		meta[key] = string(decoded)
	}
	return meta, first
}

func (u Uploads) create(w http.ResponseWriter, r *http.Request, info tus.FileInfo) {
	ref := Ref{info.ID, info.Size}
	if err := u.Authorize(r, ref); err != nil {
		u.Error(w, err)
		return
	}
	w.Header().Set("Location", UploadPath+info.ID)
	if u.Store.Has(ref) == nil {
		// Stored already: refresh its window and send no offset, so the
		// client confirms the blob before relying on it.
		if u.Store.Touch(ref.SHA256) != nil {
			replyUnavailable.send(w)
		} else {
			u.respondPlaced(w, r, ref, false, true, "", http.StatusCreated)
		}
		return
	}
	existing, err := u.Store.readUpload(info.ID)
	if err == nil {
		if existing.Size != info.Size {
			replyConflict.send(w)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
		return
	}
	if !errors.Is(err, os.ErrNotExist) {
		replyUnavailable.send(w)
		return
	}
	if err := u.Admit(r, ref); err != nil {
		u.Error(w, err)
		return
	}
	if u.Store.createUpload(info) != nil {
		replyUnavailable.send(w)
		return
	}
	if info.Size != 0 && r.Header.Get("Content-Type") != tusContent {
		w.WriteHeader(http.StatusCreated)
		return
	}
	u.write(w, r, info, http.StatusCreated)
}

// respondPlaced answers for stored bytes. A PATCH that found its bytes
// already placed by someone else does not claim to have verified them.
func (u Uploads) respondPlaced(w http.ResponseWriter, r *http.Request, ref Ref, fresh, claim bool, offset string, status int) {
	headers, err := u.Placed(r, ref, fresh)
	if err != nil {
		u.Error(w, err)
		return
	}
	maps.Copy(w.Header(), headers)
	if !claim {
		w.Header().Del(VerifiedUploadHeader)
	}
	if offset != "" {
		w.Header().Set("Upload-Offset", offset)
	}
	w.WriteHeader(status)
}

var (
	errExcessUpload      = errors.New("upload exceeds declared length")
	errUploadInterrupted = errors.New("upload request interrupted")
)

// requestBody marks errors that come from reading the request, which a
// storage failure wrapping the same error must not be mistaken for.
type requestBody struct{ io.Reader }

func (b requestBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err != nil && err != io.EOF {
		return n, fmt.Errorf("%w: %w", errUploadInterrupted, err)
	}
	return n, err
}

func (u Uploads) write(w http.ResponseWriter, r *http.Request, info tus.FileInfo, status int) {
	if r.ContentLength > info.Size-info.Offset {
		replyTooLarge.send(w)
		return
	}
	end, digest, err := u.Store.appendUpload(r.Context(), info, r.Body)
	if err != nil {
		switch {
		case errors.Is(err, errExcessUpload):
			replyTooLarge.send(w)
		case errors.Is(err, errUploadInterrupted):
			replyCut.send(w)
		default:
			replyUnavailable.send(w)
		}
		return
	}
	offset := fmt.Sprint(end)
	if end < info.Size {
		w.Header().Set("Upload-Offset", offset)
		w.WriteHeader(status)
		return
	}
	ref, fresh := Ref{info.ID, info.Size}, false
	err = finalize(w, r, func() error {
		var err error
		if digest == "" {
			err = u.Store.verifyUpload(r.Context(), ref)
		} else if digest != ref.SHA256 {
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
	case err == nil:
		u.respondPlaced(w, r, ref, fresh, fresh, offset, status)
	case errors.Is(err, ErrIntegrity):
		replyMismatch.send(w)
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		replyCut.send(w)
	default:
		replyUnavailable.send(w)
	}
}

// finalize runs the final verification and placement. When the client asked
// for progress, a ticker sends 102 responses meanwhile, so the client's idle
// check sees a live server. Only one goroutine writes to w at a time.
func finalize(w http.ResponseWriter, r *http.Request, work func() error) error {
	every, err := time.ParseDuration(r.Header.Get("X-Myce-Upload-Progress"))
	if err != nil || every <= 0 || r.Header.Get(finalizingHeader) != "1" {
		return work()
	}
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(max(every, 250*time.Millisecond))
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				w.Header().Set(finalizingHeader, "1")
				w.WriteHeader(http.StatusProcessing)
				w.Header().Del(finalizingHeader)
			}
		}
	}()
	err = work()
	close(done)
	<-stopped
	return err
}

// ServeBlob serves a stored file by digest. GET supports ranges, so a reader
// holding a prefix resumes, with the digest as ETag. HEAD confirms the exact
// bytes are stored and restarts their window. metadata answers the FileRef.
func (s *Store) ServeBlob(w http.ResponseWriter, r *http.Request, digest string, metadata bool,
	gone func(string) bool, head func(*http.Request, Ref) error, respond func(http.ResponseWriter, error)) {
	if !validHash(digest) {
		http.Error(w, "invalid file", http.StatusBadRequest)
		return
	}
	f, err := s.OpenAny(digest)
	switch {
	case errors.Is(err, os.ErrNotExist) && gone(digest):
		replyExpired.send(w)
		return
	case errors.Is(err, os.ErrNotExist):
		http.NotFound(w, r)
		return
	case err != nil:
		replyBlobFailed.send(w)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		replyBlobFailed.send(w)
		return
	}
	ref := Ref{digest, info.Size()}
	if metadata {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ref)
		return
	}
	if r.Method == http.MethodHead {
		if err := head(r, ref); err != nil {
			respond(w, err)
			return
		}
		if s.Touch(digest) != nil {
			replyBlobFailed.send(w)
			return
		}
	}
	w.Header().Set("ETag", strconv.Quote(digest))
	w.Header().Set("Cache-Control", "private, immutable")
	http.ServeContent(w, r, digest, time.Time{}, f)
}

// Upload records on disk: tus's FileInfo in uploads/<digest>.info beside the
// bytes, as earlier releases wrote it, and an optional digest record of the
// bytes accepted so far.

func (s *Store) uploadPath(digest string) string { return s.path(uploadsDir, digest) }

// Upload is one unfinished upload as the sweep sees it.
type Upload struct {
	Hash         string
	Size, Offset int64
	Modified     time.Time
}

func (s *Store) uploads() ([]Upload, error) {
	records, err := os.ReadDir(s.path(uploadsDir))
	if err != nil {
		return nil, err
	}
	var found []Upload
	for _, record := range records {
		digest, isRecord := strings.CutSuffix(record.Name(), ".info")
		info, statErr := record.Info()
		if !isRecord || !validHash(digest) || statErr != nil {
			continue
		}
		u := Upload{Hash: digest, Modified: info.ModTime()}
		if state, err := s.readUpload(digest); err == nil {
			u.Size, u.Offset = state.Size, state.Offset
		}
		if data, err := os.Stat(s.uploadPath(digest)); err == nil && data.ModTime().After(u.Modified) {
			u.Modified = data.ModTime()
		}
		found = append(found, u)
	}
	return found, nil
}

// readUpload reads an upload's record and the bytes accepted so far.
func (s *Store) readUpload(digest string) (tus.FileInfo, error) {
	var info tus.FileInfo
	data, err := os.ReadFile(s.uploadPath(digest) + ".info")
	if err != nil {
		return info, err
	}
	if json.Unmarshal(data, &info) != nil || info.ID != digest || info.MetaData["sha256"] != digest || info.Size < 0 || info.SizeIsDeferred {
		return tus.FileInfo{}, ErrIntegrity
	}
	held, err := os.Lstat(s.uploadPath(digest))
	if errors.Is(err, os.ErrNotExist) {
		// Placed, then stopped before the record was cleared.
		held, err = os.Lstat(s.BlobPath(digest))
		if err == nil && held.Size() != info.Size {
			return tus.FileInfo{}, ErrIntegrity
		}
	}
	switch {
	case err != nil:
		return tus.FileInfo{}, err
	case !held.Mode().IsRegular() || held.Size() > info.Size:
		return tus.FileInfo{}, ErrIntegrity
	}
	info.Offset = held.Size()
	return info, nil
}

func (s *Store) createUpload(info tus.FileInfo) (err error) {
	data := s.uploadPath(info.ID)
	f, err := os.OpenFile(data, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if err = errors.Join(err, f.Sync(), f.Close(), s.durable(uploadsDir)); err != nil {
			os.Remove(data)
			os.Remove(data + ".info")
		}
	}()
	os.Remove(data + digestSuffix)
	// The previous release reads the same record after a handover.
	info.Storage = map[string]string{"Type": "filestore", "Path": data, "InfoPath": data + ".info"}
	record, err := json.Marshal(info)
	if err != nil {
		return err
	}
	if err := s.writeUploadRecord(info.ID+".info", record, true); err != nil {
		return err
	}
	at := s.Now()
	return errors.Join(os.Chtimes(data, at, at), os.Chtimes(data+".info", at, at))
}

func (s *Store) writeUploadRecord(name string, data []byte, durable bool) error {
	uploads, err := os.OpenRoot(s.path(uploadsDir))
	if err != nil {
		return err
	}
	defer uploads.Close()
	return writeRecord(uploads, name, data, 0600, durable)
}

// appendUpload adds bytes at the accepted offset. It returns the digest when
// the upload is complete and every byte was hashed; a cut keeps its prefix.
func (s *Store) appendUpload(ctx context.Context, info tus.FileInfo, body io.Reader) (int64, string, error) {
	// The request body reports no copy progress; it cancels with ctx.
	src := requestBody{cancelReader{ctx, body}}
	data := s.uploadPath(info.ID)
	f, err := os.OpenFile(data, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) && info.Offset == info.Size {
		// Placed, then stopped before the record was cleared (readUpload
		// checked the blob's size). Only an empty body may follow.
		if err := endOfBody(src); err != nil {
			return info.Offset, "", err
		}
		return info.Offset, info.ID, nil
	}
	if err != nil {
		return info.Offset, "", err
	}
	defer f.Close()
	if held, err := f.Stat(); err != nil || !held.Mode().IsRegular() || held.Size() != info.Offset {
		return info.Offset, "", errors.Join(ErrIntegrity, err)
	}
	// A digest record vouching for the whole prefix lets the hash continue;
	// otherwise placement hashes the upload once, rather than every PATCH
	// rereading a growing prefix.
	h, hashing := loadDigest(data, f, info.Offset)
	sink := io.Writer(io.NewOffsetWriter(f, info.Offset))
	if hashing {
		sink = io.MultiWriter(sink, h)
	}
	want := info.Size - info.Offset
	n, copyErr := io.Copy(sink, io.LimitReader(src, want))
	if copyErr == nil && n == want {
		if copyErr = endOfBody(src); errors.Is(copyErr, errExcessUpload) {
			return info.Offset, "", errors.Join(copyErr, f.Truncate(info.Offset))
		}
	}
	at := s.Now()
	if err := errors.Join(f.Sync(), os.Chtimes(data, at, at), os.Chtimes(data+".info", at, at)); err != nil {
		return info.Offset, "", err
	}
	end := info.Offset + n
	if !hashing {
		return end, "", copyErr
	}
	s.saveDigest(info.ID, h, end)
	if end < info.Size {
		return end, "", copyErr
	}
	return end, sumRef(h, end).SHA256, copyErr
}

// endOfBody requires the body to end here.
func endOfBody(src io.Reader) error {
	switch _, err := io.ReadFull(src, make([]byte, 1)); err {
	case io.EOF:
		return nil
	case nil:
		return errExcessUpload
	default:
		return err
	}
}

// cancelReader stops reading the request body once ctx ends.
type cancelReader struct {
	ctx context.Context
	src io.Reader
}

func (r cancelReader) Read(p []byte) (int, error) {
	if r.ctx.Err() != nil {
		return 0, r.ctx.Err()
	}
	return r.src.Read(p)
}

func (s *Store) verifyUpload(ctx context.Context, ref Ref) error {
	uploads, err := os.OpenRoot(s.path(uploadsDir))
	if err != nil {
		return err
	}
	defer uploads.Close()
	return verifyAt(ctx, uploads, ref.SHA256, ref)
}

// A digest record is the magic line, the big-endian byte count hashed, the
// SHA-256 state and a SHA-256 of all that.
const digestRecordMax = 512

// loadDigest resumes the hash of the first offset bytes when a record says
// it covers them and was written after the bytes last changed.
func loadDigest(data string, f *os.File, offset int64) (hash.Hash, bool) {
	h := sha256.New()
	record, err := os.Lstat(data + digestSuffix)
	if err != nil || !record.Mode().IsRegular() {
		return h, offset == 0
	}
	held, err := f.Stat()
	if err != nil {
		return h, offset == 0
	}
	bytesChanged, ok := changeTime(held)
	recordWritten, stamped := changeTime(record)
	if !ok || !stamped || !recordWritten.After(bytesChanged) {
		return h, offset == 0
	}
	raw, err := os.ReadFile(data + digestSuffix)
	head := len(digestMagic) + 8
	if err != nil || len(raw) > digestRecordMax || len(raw) < head+sha256.Size || !bytes.HasPrefix(raw, []byte(digestMagic)) {
		return h, offset == 0
	}
	body, check := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
	if sum := sha256.Sum256(body); !bytes.Equal(sum[:], check) {
		return sha256.New(), offset == 0
	}
	covered := int64(binary.BigEndian.Uint64(body[len(digestMagic):head]))
	if covered != offset || h.(encoding.BinaryUnmarshaler).UnmarshalBinary(body[head:]) != nil {
		return sha256.New(), offset == 0
	}
	return h, true
}

func (s *Store) saveDigest(digest string, h hash.Hash, covered int64) {
	state, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return
	}
	var record bytes.Buffer
	record.WriteString(digestMagic)
	binary.Write(&record, binary.BigEndian, uint64(covered))
	record.Write(state)
	sum := sha256.Sum256(record.Bytes())
	record.Write(sum[:])
	// Losing this record on a crash costs one rehash of the prefix.
	if s.writeUploadRecord(digest+digestSuffix, record.Bytes(), false) != nil {
		os.Remove(s.uploadPath(digest) + digestSuffix)
	}
}

// placeUpload moves verified bytes to their blob name; fresh is false when
// the blob was already there. The caller holds the digest's upload lock.
func (s *Store) placeUpload(ref Ref) (bool, error) {
	_, err := os.Lstat(s.BlobPath(ref.SHA256))
	fresh := errors.Is(err, os.ErrNotExist)
	if fresh {
		err = os.Rename(s.uploadPath(ref.SHA256), s.BlobPath(ref.SHA256))
	}
	if err == nil {
		err = errors.Join(s.Touch(ref.SHA256), s.durable(blobsDir))
	}
	if err != nil {
		return false, err
	}
	s.clearUpload(ref.SHA256)
	return fresh, nil
}

func (s *Store) clearUpload(digest string) {
	for _, suffix := range []string{"", ".info", digestSuffix} {
		os.Remove(s.uploadPath(digest) + suffix)
	}
	s.durable(uploadsDir)
}
