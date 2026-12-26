package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"

	"mycelium/v7/contract"
)

// Built environment images are ordinary blobs. A small record names the
// blob that holds the image for one recipe on one kind of machine, or
// lists the machines of that kind that wanted it. Records are store-local
// cache entries: losing one, or its blob expiring, only makes the next
// machine build the image itself. A fetcher renews the blob's retention
// with the ordinary HEAD before using it.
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
		want := image.Archive == (contract.FileRef{}) && image.Tree == "" && len(image.Marker) == 0 &&
			len(image.WantedBy) > 0 && !slices.Contains(image.WantedBy, "")
		if !want && (!validRef(image.Archive) || !validSHA(image.Tree) || len(image.Marker) == 0 || len(image.WantedBy) > 0) {
			writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid environment image")
			return
		}
		if ok, err := s.Stat(r.Context(), image.Archive); !want && (err != nil || !ok) {
			writeError(w, http.StatusConflict, "file_unknown", "upload the image archive before naming it")
			return
		}
		if err := s.putEnvironmentImage(path, image); err != nil {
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
	// Keep the opened identity through the archive check. A rooted open
	// lets a publisher rename over the record while it is open on Windows.
	f, err := os.OpenInRoot(filepath.Dir(path), filepath.Base(path))
	if missing(err) {
		return image, false, nil
	}
	if err != nil {
		return image, false, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return image, false, err
	}
	if json.Unmarshal(data, &image) != nil {
		return image, false, s.removeEnvironmentImage(path, f)
	}
	if !image.Published() {
		return image, true, nil
	}
	ok, err := s.Stat(ctx, image.Archive)
	if err != nil || ok {
		return image, ok, err
	}
	return image, false, s.removeEnvironmentImage(path, f)
}

// Fetching archive status can race a new publication. Remove only the
// record this lookup opened. Publications always replace it by rename.
func (s *Store) removeEnvironmentImage(path string, opened *os.File) error {
	read, err := opened.Stat()
	if err != nil {
		return err
	}
	s.imageMu.Lock()
	defer s.imageMu.Unlock()
	current, err := os.Stat(path)
	if missing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(current, read) {
		return nil
	}
	return os.Remove(path)
}

// putEnvironmentImage records a published image, or adds a want's
// machines to those already waiting. A want never replaces a publication.
func (s *Store) putEnvironmentImage(path string, image contract.EnvironmentImage) error {
	s.imageMu.Lock()
	defer s.imageMu.Unlock()
	if !image.Published() {
		var old contract.EnvironmentImage
		data, err := os.ReadFile(path)
		if err != nil && !missing(err) {
			return err
		}
		if err == nil && json.Unmarshal(data, &old) == nil {
			if old.Published() {
				return nil
			}
			image.WantedBy = append(image.WantedBy, old.WantedBy...)
			slices.Sort(image.WantedBy)
			image.WantedBy = slices.Compact(image.WantedBy)
		}
	}
	data, err := json.Marshal(image)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return writeAtomic(path, data)
}

// GetEnvironmentImage reads the record for id: a published image, whose
// archive it renews, or a want.
func (t *transfer) GetEnvironmentImage(ctx context.Context, id string) (image contract.EnvironmentImage, found bool, err error) {
	err = untilAnswered(ctx, func(p *pace) (err error) {
		image, found, err = t.getEnvironmentImage(ctx, p, id)
		return err
	})
	return image, found, err
}

// untilAnswered repeats ask until the queue replies: a slow or restarting
// queue says nothing about whether an image exists, and a wrong guess costs
// a full build. A refusal is an answer. A reply that something is wrong for now
// gets five tries, about 15 seconds unless the queue asks for longer waits, so
// a queue in trouble cannot hold up a build for good.
func untilAnswered(ctx context.Context, ask func(*pace) error) error {
	p := &pace{}
	for troubled := 0; ; {
		err := ask(p)
		if err == nil || !retryable(err) {
			return err
		}
		var reply *contract.APIError
		if errors.As(err, &reply) {
			if troubled++; troubled == 5 {
				return err
			}
		}
		if err := p.wait(ctx, err); err != nil {
			return err
		}
	}
}

func (t *transfer) getEnvironmentImage(ctx context.Context, p *pace, id string) (contract.EnvironmentImage, bool, error) {
	var image contract.EnvironmentImage
	resp, done, err := t.do(ctx, p, http.MethodGet, environmentImagesPath+id, nil, 0, nil)
	if err != nil {
		return image, false, err
	}
	defer done()
	switch resp.StatusCode {
	case http.StatusNotFound:
		return image, false, nil
	case http.StatusOK:
		if err := json.NewDecoder(io.LimitReader(resp.Body, jsonLimit)).Decode(&image); err != nil {
			return image, false, &contract.APIError{Status: http.StatusBadGateway, Code: "request_failed", Message: "the reply is not an environment image record: " + err.Error()}
		}
		if !image.Published() {
			return image, true, nil
		}
		// Renew the archive's retention, and miss if it expired since.
		ok, err := t.stored(ctx, p, image.Archive)
		return image, ok, err
	}
	return image, false, apiError(resp)
}

// PutEnvironmentImage names an uploaded archive as the image for id, or
// asks for one on behalf of the machines in WantedBy.
func (t *transfer) PutEnvironmentImage(ctx context.Context, id string, image contract.EnvironmentImage) error {
	data, err := json.Marshal(image)
	if err != nil {
		return err
	}
	header := map[string]string{"Content-Type": "application/json"}
	return untilAnswered(ctx, func(p *pace) error {
		resp, done, err := t.do(ctx, p, http.MethodPut, environmentImagesPath+id, bytes.NewReader(data), int64(len(data)), header)
		if err != nil {
			return err
		}
		defer done()
		if resp.StatusCode != http.StatusNoContent {
			return apiError(resp)
		}
		return nil
	})
}
