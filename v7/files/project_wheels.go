package files

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

const projectWheelsPath = "/api/files/project-wheels/"

func projectWheelURL(project, digest string) string {
	return fmt.Sprintf("%s%x/%s", projectWheelsPath, sha256.Sum256([]byte(project)), digest)
}

func (s *Store) projectWheelPath(scope, digest string) string {
	return filepath.Join(s.root, "project-wheels", scope, digest)
}

// ProjectWheelPresent checks a wheel in this project's namespace only.
func (s *Store) ProjectWheelPresent(project string, ref contract.FileRef) (bool, error) {
	if !validRef(ref) || ref.SizeBytes == 0 {
		return false, ErrIntegrity
	}
	path := s.projectWheelPath(fmt.Sprintf("%x", sha256.Sum256([]byte(project))), ref.SHA256)
	info, err := os.Lstat(path)
	if missing(err) {
		return false, nil
	}
	return err == nil && info.Mode().IsRegular() && info.Size() == ref.SizeBytes, err
}

func (s *Store) serveProjectWheel(w http.ResponseWriter, r *http.Request) {
	scope, digest := r.PathValue("scope"), r.PathValue("hash")
	if !validSHA(scope) || !validSHA(digest) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid wheel scope or digest")
		return
	}
	path := s.projectWheelPath(scope, digest)
	if r.Method == http.MethodPut {
		if r.ContentLength <= 0 || r.ContentLength == math.MaxInt64 {
			writeError(w, http.StatusLengthRequired, contract.CodeRequestInvalid, "wheel upload requires a positive Content-Length")
			return
		}
		if err := s.putScoped(r.Context(), r.Body, path, contract.FileRef{SHA256: digest, SizeBytes: r.ContentLength}); err != nil {
			writeFailure(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	f, err := os.Open(path)
	if missing(err) {
		writeError(w, http.StatusNotFound, "file_unknown", "this project has no stored wheel with this digest")
		return
	}
	if err != nil {
		writeFailure(w, err)
		return
	}
	defer f.Close()
	w.Header().Set("ETag", `"`+digest+`"`)
	w.Header().Set("Cache-Control", "private, immutable")
	http.ServeContent(w, r, "", time.Time{}, f)
}

// putScoped publishes verified immutable bytes two directories beneath the
// store root, outside the public upload and file-index callbacks.
func (s *Store) putScoped(ctx context.Context, src io.Reader, path string, ref contract.FileRef) error {
	info, err := os.Lstat(path)
	switch {
	case err == nil && info.Mode().IsRegular():
		if info.Size() == ref.SizeBytes {
			switch err := verifyPart(path, ref); {
			case err == nil:
				return localfs.SyncParent(path)
			case !errors.Is(err, ErrIntegrity):
				return err
			}
		}
	case err == nil:
		return ErrIntegrity
	case !missing(err):
		return err
	}
	release, err := s.reserve(uint64(ref.SizeBytes), "upload")
	if err != nil {
		return err
	}
	defer release()
	parent := filepath.Dir(path)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	if err := localfs.SyncParent(filepath.Dir(parent)); err != nil {
		return err
	}
	if err := localfs.SyncParent(parent); err != nil {
		return err
	}
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
	if err := copyVerifiedFile(src, tmp, ref); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Concurrent verified uploads can only publish the same bytes.
	return localfs.RenameDurable(tmp, path)
}

// PutProjectWheel uploads a package independently of any job or input files.
func PutProjectWheel(ctx context.Context, base, token string, hc *http.Client, project string, f *os.File) (contract.FileRef, error) {
	ref, err := hashReader(f)
	if err != nil {
		return ref, err
	}
	if ref.SizeBytes == 0 {
		return ref, ErrIntegrity
	}
	t := &transfer{base: base, token: token, hc: hc}
	path := projectWheelURL(project, ref.SHA256)
	header := map[string]string{"Content-Type": "application/octet-stream"}
	resp, done, err := t.do(ctx, &pace{}, http.MethodPut, path, io.NewSectionReader(f, 0, ref.SizeBytes), ref.SizeBytes, header)
	if err != nil {
		return ref, err
	}
	defer done()
	if resp.StatusCode != http.StatusNoContent {
		return ref, apiError(resp)
	}
	return ref, nil
}

func (t *transfer) GetProjectWheel(ctx context.Context, project string, ref contract.FileRef, dest string) error {
	return t.get(ctx, projectWheelURL(project, ref.SHA256), ref, dest)
}
