package files

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/slowlog"
)

// Wire names of the file routes (contract.RouteUploads and friends).
const (
	uploadsPath       = "/api/files/uploads/"
	blobsPath         = "/api/files/blobs/"
	tusVersion        = "1.0.0"
	tusContent        = "application/offset+octet-stream"
	verifiedHead      = "X-Myce-Verified-Upload" // a final PATCH names the digest it placed
	resultUpload      = "X-Myce-Result-Upload"
	inputUploadHeader = "X-Myce-Input-Upload"
	joinUpload        = "X-Myce-Join-Upload" // wait for a live writer before reading a competing body
	jsonLimit         = 8 * mib
)

type resultOwner struct {
	contract.AttemptRef
	contract.WorkerSession
}

// ForResult identifies an exited attempt sending outputs or its final save.
func ForResult(ctx context.Context, ref contract.AttemptRef, session contract.WorkerSession) context.Context {
	return context.WithValue(ctx, resultOwner{}, resultOwner{ref, session})
}

var staleResultUpload = &contract.APIError{
	Status: http.StatusConflict, Code: contract.CodeRequestStale, Message: "resuming a result upload requires a current exited attempt",
}

func (s *Store) uploadKind(r *http.Request) uploadKind {
	if claim := r.Header.Get(resultUpload); claim != "" {
		var owner resultOwner
		if s.result != nil && json.Unmarshal([]byte(claim), &owner) == nil &&
			s.result(owner.AttemptRef, owner.WorkerSession) {
			return uploadResult
		}
		return uploadInput
	}
	if r.Header.Get(inputUploadHeader) == "1" {
		return uploadInput
	}
	return uploadOrdinary
}

// Handler serves every /api/files/ route: tus uploads, blob reads, the
// capacity preflight and input claims. Package api
// mounts it behind authentication.
func (s *Store) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(uploadsPath, s.serveUploads)
	mux.HandleFunc("PUT "+projectWheelsPath+"{scope}/{hash}", s.serveProjectWheel)
	mux.HandleFunc("GET "+projectWheelsPath+"{scope}/{hash}", s.serveProjectWheel)
	mux.HandleFunc(contract.RouteEnvironmentImagePut, s.serveEnvironmentImage)
	mux.HandleFunc(contract.RouteEnvironmentImage, s.serveEnvironmentImage)
	mux.HandleFunc(contract.RouteBlob, s.serveBlob)
	if s.reuseFiles != nil {
		mux.HandleFunc(contract.RouteReuseFiles, s.serveReuseFiles)
	}
	mux.HandleFunc(contract.RouteBlobChunks, s.serveBlobChunks)
	mux.HandleFunc("POST /api/files/preflight", s.servePreflight)
	mux.HandleFunc("POST /api/files/input-claims", serveClaim)
	mux.HandleFunc(contract.RouteHoldings, s.serveHoldings)
	mux.HandleFunc("GET "+holdingsPath, s.serveHoldings)
	mux.HandleFunc(contract.RouteLeaving, s.serveLeaving)
	mux.HandleFunc(contract.RouteHolders, s.serveHolders)
	mux.HandleFunc(contract.RouteSuspects, s.serveSuspects)
	return s.takeBack(mux)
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
	case errors.Is(err, ErrIntegrity):
		writeError(w, http.StatusBadRequest, "file_upload_integrity", "uploaded bytes do not match the declared SHA-256 and size")
	case errors.Is(err, errUploadConflict):
		writeError(w, http.StatusConflict, "file_upload_conflict", "upload conflicts with stored state")
	case errors.Is(err, errUploadMissing):
		writeError(w, http.StatusNotFound, "file_upload_not_found", "upload session not found; check the stored file before resuming")
	case errors.Is(err, errUploadInterrupted), errors.Is(err, context.Canceled):
		writeError(w, http.StatusRequestTimeout, "file_upload_interrupted", "upload request interrupted")
	default:
		writeError(w, http.StatusServiceUnavailable, "file_upload_unavailable", "upload storage unavailable")
	}
}

// ---- Blobs ----------------------------------------------------------------

const localBlobHeader = "Myce-Local-Blob"

var slowFileReuse, slowFileUpload slowlog.Logger

func logSlowFileRequest(logger *slowlog.Logger, operation string, start time.Time, ctx context.Context) {
	if elapsed := time.Since(start); elapsed >= slowlog.Threshold {
		logger.Printf("files: slow %s elapsed=%s canceled=%t", operation, elapsed.Round(time.Millisecond), ctx.Err() != nil)
	}
}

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
	head := r.Method == http.MethodHead
	if head {
		defer logSlowFileRequest(&slowFileReuse, "blob HEAD", time.Now(), r.Context())
	}
	localOnly := head && r.Header.Get(localBlobHeader) == "1"
	f, info, gone, err := s.openLocal(sha, -1)
	if f == nil && !gone && err == nil {
		localOnly = localOnly || head && s.needLocal != nil && s.needLocal(sha)
		if !localOnly {
			f, info, gone, err = s.findCold(sha, -1)
		}
	}
	if f != nil {
		defer f.Close()
	}
	if r.Method == http.MethodHead {
		// Senders with the bytes can restore a hot copy. GET still
		// reports the outage to callers who need the queue's copy.
		err = nil
		if !s.canReuse(sha) {
			f = nil
			localOnly = localOnly || s.needLocal != nil && s.needLocal(sha)
		}
	}
	if f == nil && !gone && !localOnly {
		// Neither the store nor its cold tier has the bytes. A file the
		// store handed to machines that keep it is read from them, whatever
		// the cold tier answered for it.
		if present, _ := s.index.elsewhere(sha, -1); present {
			s.relayBlob(w, r, sha)
			return
		}
	}
	if f == nil && !gone && r.Method != http.MethodHead {
		doubt, _ := s.doubted(sha)
		if at, statErr := os.Lstat(s.blobPath(sha)); statErr == nil && (doubt || err != nil) {
			s.doubt(blobFile(contract.FileRef{SHA256: sha, SizeBytes: at.Size()}))
		}
		if s.lost(sha) { // only wrong bytes stay wrong
			writeError(w, http.StatusUnprocessableEntity, contract.CodeFileDamaged, "the only copy of this file is damaged; upload it again")
			return
		} else if doubt && err == nil {
			err = unavailable()
		}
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
	if err != nil || gone {
		writeBlobExpiry(w, gone, err)
		return
	}
	if f == nil {
		if localOnly {
			writeError(w, http.StatusNotFound, "file_not_found", "file is not stored locally")
			return
		}
		s.relayBlob(w, r, sha)
		return
	}
	w.Header().Set("ETag", `"`+sha+`"`)
	w.Header().Set("Cache-Control", "private, immutable")
	serveFile(w, r, f, info.Size(), &s.index.served)
}

// serveReuseFiles confirms hot files for a sender that already froze its
// inputs. A miss takes the existing single-file path, including cold copies,
// peer custody and upload recovery.
func (s *Store) serveReuseFiles(w http.ResponseWriter, r *http.Request) {
	var refs []contract.FileRef
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&refs); err != nil || len(refs) > contract.ReuseFilesLimit {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file reuse batch")
		return
	}
	for _, ref := range refs {
		if !validRef(ref) {
			writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file identity")
			return
		}
	}
	reused, err := s.reuseFiles(r.Context(), refs, func(ctx context.Context, ref contract.FileRef) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return s.presentLocal(ref.SHA256, ref.SizeBytes)
	})
	if err != nil {
		writeFailure(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(reused)
}

// serveBlobChunks lists the chunks of a file the store itself holds. A
// reader without the list fetches the file whole, by the route that answers
// for expired, cold and handed-off files.
func (s *Store) serveBlobChunks(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("hash")
	if validSHA(sha) {
		if f, _, _, _ := s.openLocal(sha, -1); f != nil {
			defer f.Close()
			serveChunks(w, r, f)
			return
		}
	}
	writeError(w, http.StatusNotFound, "file_unknown", "this store holds no such file")
}

func writeBlobExpiry(w http.ResponseWriter, gone bool, err error) {
	var storage *contract.APIError
	if errors.As(err, &storage) && storage.Code == contract.CodeFileStoreUnavailable {
		writeError(w, http.StatusServiceUnavailable, storage.Code, storage.Message)
	} else if err != nil {
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file read failed")
	} else if gone {
		writeError(w, http.StatusGone, contract.CodeResultExpired, "stored job files expired after the retention window")
	}
}

func (s *Store) holderRequest(ctx context.Context, h contract.FileHolder, method, sha string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, h.URL+blobsPath+sha, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+cmp.Or(h.Key, s.peerToken))
	return req, nil
}

// askHolder asks a machine for a file it holds.
func (s *Store) askHolder(ctx context.Context, h contract.FileHolder, method, sha string, from http.Header) (*http.Response, error) {
	req, err := s.holderRequest(ctx, h, method, sha)
	if err != nil {
		return nil, err
	}
	for _, name := range []string{"Range", "If-Range", acceptHeader} {
		if v := from.Get(name); v != "" {
			req.Header.Set(name, v)
		}
	}
	res, err := (&http.Client{Transport: contract.PinnedTransport(h.Pin)}).Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusPartialContent {
		res.Body.Close()
		return nil, fmt.Errorf("%s answered %s", h.Machine, res.Status)
	}
	return res, nil
}

// relayBlob answers for a file the store handed to the machines that keep
// it, by passing the request to one of them.
// The caller verifies the digest as it does for the store's bytes.
func (s *Store) relayBlob(w http.ResponseWriter, r *http.Request, sha string) {
	present, known := s.index.elsewhere(sha, -1)
	if !known {
		writeError(w, http.StatusNotFound, "file_unknown", "no stored file has this digest")
		return
	}
	if present && r.Method == http.MethodHead && s.reused != nil {
		// A sender is about to reuse these bytes: their retention age
		// starts again, as it does for bytes in the store.
		s.index.mu.RLock()
		size, _ := s.index.file(sha)
		s.index.mu.RUnlock()
		if ok, err := s.reused(r.Context(), contract.FileRef{SHA256: sha, SizeBytes: size}); err != nil {
			writeFailure(w, err)
			return
		} else if !ok {
			writeError(w, http.StatusNotFound, "file_unknown", "no stored file has this digest")
			return
		}
	}
	if present {
		for _, h := range s.index.Holders(sha, "") {
			res, err := s.askHolder(r.Context(), h, r.Method, sha, r.Header)
			if err != nil {
				continue
			}
			defer res.Body.Close()
			for _, name := range []string{"Content-Length", "Content-Range", "Accept-Ranges", "ETag", "Cache-Control", encodingHeader} {
				if v := res.Header.Get(name); v != "" {
					w.Header().Set(name, v)
				}
			}
			w.WriteHeader(res.StatusCode)
			if _, err := io.Copy(w, res.Body); err != nil {
				panic(http.ErrAbortHandler)
			}
			return
		}
	}
	if r.Method == http.MethodHead {
		// No machine that keeps it answers. A sender asking has the bytes,
		// and can store them again.
		writeError(w, http.StatusNotFound, "file_unknown", "no machine that keeps this file can be reached")
		return
	}
	writeFailure(w, unavailable())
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
	sizes := make(map[string]int64, len(manifest))
	for _, ref := range manifest {
		if !validRef(ref) {
			writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file identity")
			return
		}
		if size, seen := sizes[ref.SHA256]; seen && size != ref.SizeBytes {
			writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "one file digest has conflicting sizes")
			return
		}
		sizes[ref.SHA256] = ref.SizeBytes
	}
	var need uint64
	for sha, size := range sizes {
		ok, err := s.present(sha, size)
		var api *contract.APIError
		if err != nil && !(errors.As(err, &api) && api.Code == contract.CodeFileStoreUnavailable) {
			writeFailure(w, err)
			return
		}
		if !ok {
			need = contract.AddBytes(need, uint64(size))
		}
	}
	if need != 0 {
		if err := s.admitRequest(need, "preflight"); err != nil {
			writeFailure(w, err)
			return
		}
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
		defer logSlowFileRequest(&slowFileUpload, "upload POST", time.Now(), r.Context())
		s.create(w, r)
	case !validSHA(sha):
		writeError(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
	case r.Method == http.MethodHead:
		st, err := s.readUpload(sha)
		if err != nil {
			uploadReadFailure(w, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		setUploadProgress(w, st)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPatch:
		defer logSlowFileRequest(&slowFileUpload, "upload PATCH", time.Now(), r.Context())
		s.patch(w, r, sha)
	default:
		writeError(w, http.StatusMethodNotAllowed, "file_upload_method_unsupported", "upload method is not supported")
	}
}

func setUploadProgress(w http.ResponseWriter, st uploadState) {
	w.Header().Set("Upload-Offset", strconv.FormatInt(st.Offset, 10))
	w.Header().Set("Upload-Length", strconv.FormatInt(st.Size, 10))
}

func uploadReadFailure(w http.ResponseWriter, err error) {
	if missing(err) {
		err = errUploadMissing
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
// confirms them with HEAD on the blob. Advertise cooperative uploads so
// pinned clients can defer their PATCH body until the first store read.
func (s *Store) create(w http.ResponseWriter, r *http.Request) {
	ref, ok := declared(r)
	if !ok {
		writeError(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	}
	_, release, err := s.acquire(r.Context(), ref.SHA256, r.Header.Get(joinUpload) == "1")
	if err != nil {
		writeFailure(w, err)
		return
	}
	defer release()
	w.Header().Set(joinUpload, "1")
	w.Header().Set(acceptHeader, encodingZstd) // the PATCH body may be compressed
	w.Header().Set("Location", uploadsPath+ref.SHA256)
	if ok, err := s.presentLocal(ref.SHA256, ref.SizeBytes); err != nil || ok {
		if err != nil {
			writeFailure(w, err)
			return
		}
		w.WriteHeader(http.StatusCreated)
		return
	}
	st, err := s.createUpload(ref, s.uploadKind(r))
	if err != nil {
		writeFailure(w, err)
		return
	}
	if ref.SizeBytes == 0 {
		if st, err = s.appendUpload(st, http.NoBody); err == nil {
			err = s.finishUpload(st)
		}
		if err != nil {
			writeFailure(w, err)
			return
		}
		w.Header().Set(verifiedHead, ref.SHA256)
	} else {
		setUploadProgress(w, st)
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Store) patch(w http.ResponseWriter, r *http.Request, sha string) {
	offset, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
	if r.Header.Get("Content-Type") != tusContent || err != nil || offset < 0 {
		writeError(w, http.StatusBadRequest, "file_upload_invalid", "invalid upload request")
		return
	}
	ctx, release, err := s.acquire(r.Context(), sha, r.Header.Get(joinUpload) == "1")
	if err != nil {
		writeFailure(w, err)
		return
	}
	defer release()
	st, err := s.readUpload(sha)
	if err != nil {
		uploadReadFailure(w, err)
		return
	}
	// A result session's digest and reserved size survive a worker or
	// queue upgrade. An older sender can finish that reservation, while
	// a sender using the newer headers must present a current result claim.
	if st.Result && s.result != nil && s.uploadKind(r) == uploadInput {
		writeFailure(w, staleResultUpload)
		return
	}
	if offset != st.Offset {
		writeError(w, http.StatusConflict, "file_upload_offset_mismatch", "upload offset does not match accepted progress")
		return
	}
	if r.ContentLength > st.Size-st.Offset {
		writeError(w, http.StatusRequestEntityTooLarge, "file_upload_size_exceeded", "upload exceeds its declared size")
		return
	}
	if err := s.admitRequest(0, "upload"); err != nil {
		writeFailure(w, err)
		return
	}
	if st.Offset < st.Size {
		body := io.Reader(countReader{r.Body, &s.index.received})
		if r.Header.Get(joinUpload) == "1" {
			// A joiner doesn't cancel this request. Retire an abandoned
			// sender on read inactivity, never on total transfer time.
			watched, tick, stop := watchProgress(ctx, maxRetransmit)
			defer stop()
			ctx, body = watched, &ticker{r: body, tick: tick}
		}
		body, closeBody, err := original(body, r.Header)
		if err != nil {
			writeFailure(w, err)
			return
		}
		defer closeBody()
		// A takeover has to wake a blocked body read. Join the interrupt
		// before writing headers, even when the last bytes arrived in time.
		cut := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(cut)
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		})
		st, err = s.appendUpload(st, body)
		if !stop() {
			<-cut
			// In HTTP/1 the deadline can cancel the connection context,
			// including the next request on a reused socket.
			if r.ProtoMajor == 1 {
				w.Header().Set("Connection", "close")
			}
		}
		if err != nil {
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
