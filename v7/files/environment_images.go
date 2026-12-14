package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

// Built environment images are ordinary blobs. A small record names the
// blob that holds the image for one recipe on one kind of machine, or
// says that a machine of that kind wanted it (the zero record). Records
// are store-local cache entries: losing one, or its blob expiring, only
// makes the next machine build the image itself. A fetcher renews the
// blob's retention with the ordinary HEAD before using it.
const environmentImagesPath = "/api/files/environment-images/"

func (s *Store) environmentImagePath(id string) string {
	return filepath.Join(s.root, "environment-images", id+".json")
}

func (s *Store) serveEnvironmentImage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validSHA(id) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid environment image identity")
		return
	}
	path := s.environmentImagePath(id)
	if r.Method == http.MethodPut {
		var image contract.EnvironmentImage
		if !decodeJSON(w, r, &image) {
			return
		}
		want := image.Archive == (contract.FileRef{}) && image.Tree == "" && len(image.Marker) == 0
		if !want && (!validRef(image.Archive) || !validSHA(image.Tree) || len(image.Marker) == 0) {
			writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid environment image")
			return
		}
		if ok, err := s.Stat(r.Context(), image.Archive); !want && (err != nil || !ok) {
			writeError(w, http.StatusConflict, "file_unknown", "upload the image archive before naming it")
			return
		}
		data, err := json.Marshal(image)
		if err == nil {
			err = os.MkdirAll(filepath.Dir(path), 0700)
		}
		if err == nil && want {
			err = createOnce(path, data) // never replaces a published image
		} else if err == nil {
			err = writeAtomic(path, data)
		}
		if err != nil {
			writeFailure(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	image, ok, err := s.environmentImage(r.Context(), path)
	if err != nil {
		writeFailure(w, err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "file_unknown", "no environment image is published for this identity")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(image)
}

func (s *Store) environmentImage(ctx context.Context, path string) (contract.EnvironmentImage, bool, error) {
	var image contract.EnvironmentImage
	data, err := os.ReadFile(path)
	if missing(err) {
		return image, false, nil
	}
	if err != nil {
		return image, false, err
	}
	if json.Unmarshal(data, &image) != nil {
		return image, false, os.Remove(path)
	}
	if !image.Published() {
		return image, true, nil
	}
	ok, err := s.Stat(ctx, image.Archive)
	if err != nil || ok {
		return image, ok, err
	}
	return image, false, os.Remove(path)
}

// createOnce writes path unless it exists, atomically.
func createOnce(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".myce-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err := os.Link(tmp.Name(), path); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	return nil
}

// GetEnvironmentImage reads the record for id: a published image, whose
// archive it renews, or a want.
func (t *transfer) GetEnvironmentImage(ctx context.Context, id string) (contract.EnvironmentImage, bool, error) {
	var image contract.EnvironmentImage
	resp, done, err := t.do(ctx, &pace{}, http.MethodGet, environmentImagesPath+id, nil, 0, nil)
	if err != nil {
		return image, false, err
	}
	defer done()
	switch resp.StatusCode {
	case http.StatusNotFound:
		return image, false, nil
	case http.StatusOK:
		if err := json.NewDecoder(io.LimitReader(resp.Body, jsonLimit)).Decode(&image); err != nil {
			return image, false, err
		}
		if !image.Published() {
			return image, true, nil
		}
		// Renew the archive's retention, and miss if it expired since.
		ok, err := t.stored(ctx, &pace{}, image.Archive)
		return image, ok, err
	}
	return image, false, apiError(resp)
}

// PutEnvironmentImage names an uploaded archive as the image for id, or
// with the zero record asks for one.
func (t *transfer) PutEnvironmentImage(ctx context.Context, id string, image contract.EnvironmentImage) error {
	data, err := json.Marshal(image)
	if err != nil {
		return err
	}
	header := map[string]string{"Content-Type": "application/json"}
	resp, done, err := t.do(ctx, &pace{}, http.MethodPut, environmentImagesPath+id, bytes.NewReader(data), int64(len(data)), header)
	if err != nil {
		return err
	}
	defer done()
	if resp.StatusCode != http.StatusNoContent {
		return apiError(resp)
	}
	return nil
}
