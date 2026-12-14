package files

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"

	"mycelium/v7/contract"
)

// Wire names of the file routes (contract.RouteUploads and friends).
const (
	uploadsPath  = "/api/files/uploads/"
	blobsPath    = "/api/files/blobs/"
	tusVersion   = "1.0.0"
	tusContent   = "application/offset+octet-stream"
	verifiedHead = "X-Myce-Verified-Upload" // a final PATCH names the digest it placed
	jsonLimit    = 8 * mib
)

// Handler serves every /api/files/ route: tus uploads, blob reads, the
// capacity preflight, input claims and checkpoint resume reads. Package api
// mounts it behind authentication.
func (s *Store) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(uploadsPath, s.serveUploads)
	mux.HandleFunc("PUT "+projectWheelsPath+"{scope}/{hash}", s.serveProjectWheel)
	mux.HandleFunc("GET "+projectWheelsPath+"{scope}/{hash}", s.serveProjectWheel)
	mux.HandleFunc("GET "+blobsPath+"{hash}", s.serveBlob)
	mux.HandleFunc("GET /api/files/checkpoint/resume/{hash}", s.serveBlob)
	mux.HandleFunc(contract.RouteRecipe, s.serveRecipe)
	mux.HandleFunc(contract.RouteRecipePut, s.serveRecipe)
	mux.HandleFunc("POST /api/files/preflight", s.servePreflight)
	mux.HandleFunc("POST /api/files/input-claims", serveClaim)
	mux.HandleFunc(contract.RouteHoldings, s.serveHoldings)
	mux.HandleFunc("GET "+holdingsPath, s.serveHoldings)
	mux.HandleFunc(contract.RouteHolders, s.serveHolders)
	return mux
}

func writeError(w http.ResponseWriter, status int, code, text string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": text, "code": code})
}

// writeFailure answers a store error with its typed form; private causes
// never reach the body.
func writeFailure(w http.ResponseWriter, err error) {
	var api *contract.APIError
	switch {
	case errors.As(err, &api):
		if api.RetryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(api.RetryAfter/time.Second)))
		}
		writeError(w, api.Status, api.Code, api.Message)
	case errors.Is(err, errOverlong):
		writeError(w, http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size")
	case errors.Is(err, ErrIntegrity):
		writeError(w, http.StatusBadRequest, "file_upload_integrity", "uploaded bytes do not match the declared SHA-256 and size")
	case errors.Is(err, errUploadConflict):
		writeError(w, http.StatusConflict, "file_upload_conflict", "upload conflicts with stored state")
	case errors.Is(err, errUploadInterrupted), errors.Is(err, context.Canceled):
		writeError(w, http.StatusRequestTimeout, "file_upload_interrupted", "upload request interrupted")
	default:
		writeError(w, http.StatusServiceUnavailable, "file_upload_unavailable", "upload storage unavailable")
	}
}

// ---- Blobs ----------------------------------------------------------------

// serveBlob answers GET and HEAD with the exact length, the digest as ETag,
// and Range for resumed downloads. HEAD is how a sender asks whether to
// upload: bytes it then reuses must survive until it names them, so HEAD
// on the queue's store starts their retention age again (OnReused).
func (s *Store) serveBlob(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("hash")
	if !validSHA(sha) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file digest")
		return
	}
	f, info, gone, err := s.find(sha, -1)
	var storage *contract.APIError
	if r.Method == http.MethodHead && errors.As(err, &storage) && storage.Code == contract.CodeFileStoreUnavailable {
		// Senders with the bytes can restore a hot copy. GET still
		// reports the outage to callers who need the queue's copy.
		err = nil
	}
	if f != nil {
		defer f.Close()
	}
	if f != nil && r.Method == http.MethodHead && s.reused != nil {
		var ok bool
		ok, err = s.reused(r.Context(), contract.FileRef{SHA256: sha, SizeBytes: info.Size()})
		var api *contract.APIError
		if errors.As(err, &api) {
			writeFailure(w, err)
			return
		}
		if !ok && err == nil {
			f = nil
		}
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file read failed")
		return
	}
	if gone {
		writeError(w, http.StatusGone, contract.CodeResultExpired, "stored job files expired after the retention window")
		return
	}
	if f == nil {
		writeError(w, http.StatusNotFound, "file_unknown", "no stored file has this digest")
		return
	}
	w.Header().Set("ETag", `"`+sha+`"`)
	w.Header().Set("Cache-Control", "private, immutable")
	serveFile(w, r, f, info.Size(), &s.index.served)
}

// counted adds the body bytes written through it to n.
type counted struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (c counted) Write(b []byte) (int, error) {
	n, err := c.ResponseWriter.Write(b)
	c.n.Add(int64(n))
	return n, err
}

// servePreflight answers whether a manifest's missing files fit above the
// floor.
func (s *Store) servePreflight(w http.ResponseWriter, r *http.Request) {
	var manifest contract.FileManifest
	if !decodeJSON(w, r, &manifest) {
		return
	}
	var need uint64
	for _, ref := range manifest {
		if !validRef(ref) {
			writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file identity")
			return
		}
		ok, err := s.present(ref.SHA256, ref.SizeBytes)
		var api *contract.APIError
		if err != nil && !(errors.As(err, &api) && api.Code == contract.CodeFileStoreUnavailable) {
			writeFailure(w, err)
			return
		}
		if !ok {
			need += min(uint64(ref.SizeBytes), ^uint64(0)-need)
		}
	}
	if err := s.admitRequest(need, "preflight"); err != nil {
		writeFailure(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte("{\"ok\":true}\n"))
}

// serveClaim keeps answering clients that ask for an input claim before an
// upload. Bytes are kept by reference and retention, so any claim is good.
func serveClaim(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Project string           `json:"project"`
		Class   string           `json:"class,omitempty"`
		File    contract.FileRef `json:"file"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Project == "" || !validRef(req.File) {
		writeError(w, http.StatusBadRequest, "job_spec_invalid", "an input claim names a project and a file")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"id": "claim-" + req.File.SHA256, "project": req.Project, "class": req.Class, "file": req.File})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, jsonLimit))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid request body")
		return false
	}
	return true
}

// ---- tus 1.0 ----------------------------------------------------------------

// serveUploads is the tus 1.0 core protocol with creation, keyed by the
// digest the client declares: POST /api/files/uploads/ creates, HEAD
// .../SHA256 reports the accepted offset, PATCH .../SHA256 appends.
// Bytes become a blob only when they verify.
func (s *Store) serveUploads(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Tus-Resumable", tusVersion)
	if r.Method == http.MethodOptions {
		w.Header().Set("Tus-Version", tusVersion)
		w.Header().Set("Tus-Extension", "creation")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Header.Get("Tus-Resumable") != tusVersion {
		writeError(w, http.StatusPreconditionFailed, "file_upload_version_unsupported", "missing or unsupported Tus-Resumable version")
		return
	}
	sha := strings.TrimPrefix(r.URL.Path, uploadsPath)
	switch {
	case sha == "" && r.Method == http.MethodPost:
		s.create(w, r)
	case !validSHA(sha):
		writeError(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
	case r.Method == http.MethodHead:
		st, err := s.uploadOffset(sha)
		if err != nil {
			uploadReadFailure(w, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Upload-Offset", strconv.FormatInt(st.Offset, 10))
		w.Header().Set("Upload-Length", strconv.FormatInt(st.Size, 10))
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPatch:
		s.patch(w, r, sha)
	default:
		writeError(w, http.StatusMethodNotAllowed, "file_upload_method_unsupported", "upload method is not supported")
	}
}

func (s *Store) uploadOffset(sha string) (uploadState, error) {
	lock := &s.states[shardNumber(sha)]
	lock.Lock()
	defer lock.Unlock()
	if s.uploadRestoring(sha) {
		return uploadState{}, unavailable()
	}
	return s.readUploadLocked(sha)
}

func (s *Store) uploadRestoring(sha string) bool {
	if s.cold == nil {
		return false
	}
	_, pending := s.cold.uploads.Load(sha)
	return pending
}

// Recheck after acquiring the writer in case the maintenance pass discovered
// this legacy digest while the request was waiting for an older writer.
func (s *Store) acquireUpload(ctx context.Context, sha string) (context.Context, func(), error) {
	if s.uploadRestoring(sha) {
		return nil, nil, unavailable()
	}
	ctx, release, err := s.acquire(ctx, sha)
	if err == nil && s.uploadRestoring(sha) {
		release()
		return nil, nil, unavailable()
	}
	return ctx, release, err
}

func uploadReadFailure(w http.ResponseWriter, err error) {
	if missing(err) {
		writeError(w, http.StatusNotFound, "file_upload_not_found", "upload session not found; check the stored file before resuming")
		return
	}
	writeFailure(w, err)
}

// declared reads Upload-Length and the sha256 entry of Upload-Metadata.
func declared(r *http.Request) (contract.FileRef, bool) {
	if r.Header.Get("Upload-Defer-Length") != "" || r.Header.Get("Upload-Concat") != "" {
		return contract.FileRef{}, false
	}
	return contract.DeclaredUpload(r.Header.Get("Upload-Metadata"), r.Header.Get("Upload-Length"))
}

// create opens a session. Bytes already stored need no session; the client
// confirms them with HEAD on the blob. Creating takes over the session from
// any older request, so the offset a following HEAD reports is settled.
func (s *Store) create(w http.ResponseWriter, r *http.Request) {
	ref, ok := declared(r)
	if !ok {
		writeError(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	}
	_, release, err := s.acquireUpload(r.Context(), ref.SHA256)
	if err != nil {
		writeFailure(w, err)
		return
	}
	defer release()
	w.Header().Set("Location", uploadsPath+ref.SHA256)
	w.Header().Set(acceptHeader, encodingZstd) // a PATCH may send its bytes compressed
	if ok, err := s.presentLocal(ref.SHA256, ref.SizeBytes); err != nil || ok {
		if err != nil {
			writeFailure(w, err)
			return
		}
		w.WriteHeader(http.StatusCreated)
		return
	}
	if err := s.createUpload(ref); err != nil {
		writeFailure(w, err)
		return
	}
	if ref.SizeBytes == 0 {
		st, _ := s.readUpload(ref.SHA256)
		if st, err = s.appendUpload(st, http.NoBody); err == nil {
			err = s.finishUpload(st)
		}
		if err != nil {
			writeFailure(w, err)
			return
		}
		w.Header().Set(verifiedHead, ref.SHA256)
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Store) patch(w http.ResponseWriter, r *http.Request, sha string) {
	offset, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
	if r.Header.Get("Content-Type") != tusContent || err != nil || offset < 0 {
		writeError(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	}
	ctx, release, err := s.acquireUpload(r.Context(), sha)
	if err != nil {
		writeFailure(w, err)
		return
	}
	defer release()
	// A takeover cancels ctx, but cancellation can't wake a body read already
	// blocked on a silent sender: cut that read, and give up the session only
	// after the cut ran.
	cut := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(cut)
		_ = http.NewResponseController(w).SetReadDeadline(time.Now())
	})
	defer func() {
		if !stop() {
			<-cut
		}
	}()
	st, err := s.readUpload(sha)
	if err != nil {
		uploadReadFailure(w, err)
		return
	}
	if offset != st.Offset {
		writeError(w, http.StatusConflict, "file_upload_offset_mismatch", "upload offset does not match accepted progress")
		return
	}
	wire := countReader{r.Body, &s.index.received}
	body := io.Reader(wire)
	switch r.Header.Get(encodingHeader) {
	case "":
		if r.ContentLength > st.Size-st.Offset {
			writeError(w, http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size")
			return
		}
	case encodingZstd:
		dec, err := zstd.NewReader(wire, zstd.WithDecoderConcurrency(1))
		if err != nil {
			writeFailure(w, err)
			return
		}
		defer dec.Close()
		body = &bounded{r: dec, left: st.Size - st.Offset}
	default:
		writeError(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	}
	if st.Offset < st.Size {
		st, err = s.appendUpload(st, body)
		if err != nil {
			writeFailure(w, err)
			return
		}
	}
	if body != io.Reader(wire) {
		// The frame ends after the declared bytes: read its trailer, and
		// refuse anything past it.
		if _, err := io.Copy(io.Discard, body); err != nil {
			writeFailure(w, err)
			return
		}
	}
	if st.Offset == st.Size {
		if err := s.finishUpload(st); err != nil {
			writeFailure(w, err)
			return
		}
		w.Header().Set(verifiedHead, sha)
	}
	w.Header().Set("Upload-Offset", strconv.FormatInt(st.Offset, 10))
	w.WriteHeader(http.StatusNoContent)
}

// serveRecipe keeps and serves the recipes uploaders give for stored
// files. The queue never cuts one itself: that would read the whole blob
// on the disk every transfer already leans on. A recipe is checked against
// the file's size here and chunk by chunk by whoever uses it; it lives as
// long as its blob.
func (s *Store) serveRecipe(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("hash")
	if !validSHA(sha) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file digest")
		return
	}
	f, info, gone, err := s.find(sha, -1)
	if f != nil {
		defer f.Close()
	}
	switch {
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file read failed")
		return
	case gone:
		writeError(w, http.StatusGone, contract.CodeResultExpired, "stored job files expired after the retention window")
		return
	case f == nil:
		writeError(w, http.StatusNotFound, "file_unknown", "no stored file has this digest")
		return
	}
	if r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Cache-Control", "private, immutable")
		http.ServeFile(w, r, s.recipePath(sha))
		return
	}
	limit := (info.Size()/minChunk + 1) * recipeRecord
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if _, ok := parseRecipe(raw, info.Size()); err != nil || !ok || !chunked(info.Size()) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid recipe")
		return
	}
	if err := os.MkdirAll(filepath.Dir(s.recipePath(sha)), 0o700); err == nil {
		err = writeAtomic(s.recipePath(sha), raw)
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file write failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
