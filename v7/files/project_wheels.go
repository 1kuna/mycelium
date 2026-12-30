package files

import (
	"context"
	"crypto/sha256"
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

const (
	projectWheelsPath = "/api/files/project-wheels/"
	wheelsFolder      = "project-wheels"
)

// WheelScope is the folder of a project's wheels.
func WheelScope(project string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(project))) }

func projectWheelURL(project, digest string) string {
	return projectWheelsPath + WheelScope(project) + "/" + digest
}

func (s *Store) projectWheelPath(scope, digest string) string {
	return filepath.Join(s.root, wheelsFolder, scope, digest)
}

func wheelFile(path string, size int64) storedFile {
	return storedFile{contract.FileRef{SHA256: filepath.Base(path), SizeBytes: size}, path}
}

// openProjectWheel reads the share's copy when the local one is gone.
func (s *Store) openProjectWheel(scope, digest string) (*os.File, error) {
	f, err := os.Open(s.projectWheelPath(scope, digest))
	if err == nil || s.cold == nil {
		return f, err
	}
	root, shareErr := s.cold.open()
	if shareErr != nil {
		return nil, unavailable()
	}
	defer root.Close()
	return root.Open(filepath.Join(wheelsFolder, scope, digest))
}

// ProjectWheelPresent checks a wheel in this project's namespace only.
func (s *Store) ProjectWheelPresent(project string, ref contract.FileRef) (bool, error) {
	if !validRef(ref) || ref.SizeBytes == 0 {
		return false, ErrIntegrity
	}
	f, err := s.openProjectWheel(WheelScope(project), ref.SHA256)
	if missing(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	f, _, _, err = checkedBlob(f, ref.SizeBytes)
	if f == nil {
		return false, err
	}
	return true, f.Close()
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
		if err := s.putProjectWheel(r.Context(), r.Body, path, contract.FileRef{SHA256: digest, SizeBytes: r.ContentLength}); err != nil {
			writeFailure(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	f, err := s.openProjectWheel(scope, digest)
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

func (s *Store) putProjectWheel(ctx context.Context, src io.Reader, path string, ref contract.FileRef) error {
	info, err := os.Lstat(path)
	switch {
	case err == nil && info.Mode().IsRegular():
		if info.Size() == ref.SizeBytes {
			if verifyPart(path, ref) == nil {
				return localfs.SyncParent(path)
			}
		}
	case err == nil:
		return ErrIntegrity
	case !missing(err):
		return err
	}
	release, err := s.reserve(uint64(ref.SizeBytes), "upload", false)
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
	if err := localfs.RenameDurable(tmp, path); err != nil {
		return err
	}
	if s.cold != nil {
		rel, err := filepath.Rel(s.root, path)
		if err != nil {
			return err
		}
		s.damaged.Delete(rel)
		s.cold.copies.landed(wheelFile(rel, ref.SizeBytes))
	}
	return nil
}

// PutProjectWheel uploads a package independently of any job or input files.
func PutProjectWheel(ctx context.Context, base, token string, hc *http.Client, project string, f *os.File, slowed func(string)) (contract.FileRef, error) {
	t := &transfer{base: base, token: token, hc: hc, gentle: true, slowed: slowed}
	return t.putWheel(ctx, func(sha string) string { return projectWheelURL(project, sha) }, f)
}

func (t *transfer) putWheel(ctx context.Context, path func(sha string) string, f *os.File) (contract.FileRef, error) {
	ref, err := hashReader(f)
	if err != nil {
		return ref, err
	}
	if ref.SizeBytes == 0 {
		return ref, ErrIntegrity
	}
	header := map[string]string{"Content-Type": "application/octet-stream"}
	if t.handsBack { // the answer can come without a look at the bytes
		header["Expect"] = "100-continue"
	}
	resp, done, err := t.do(ctx, &pace{}, http.MethodPut, path(ref.SHA256), io.NewSectionReader(f, 0, ref.SizeBytes), ref.SizeBytes, header)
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
	return t.get(ctx, projectWheelURL(project, ref.SHA256), ref, dest, false, nil, false)
}
