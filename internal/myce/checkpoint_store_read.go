package myce

import (
	"net/http"
	"os"
	"path/filepath"
	"time"

	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"
)

// A verified local copy is the normal resume source. Releases that discarded
// the local blob after mirroring can still restore their accepted generation.
func serveAcceptedCheckpoint(w http.ResponseWriter, r *http.Request, store *FileStore, root, mirror, destination string, ref FileRef) {
	if store != nil {
		if mirror == "" {
			serveStoredJobFileBlob(w, r, store, jobfiles.Store{Dir: store.root}, ref.SHA256, false)
			return
		}
		store.restoreMissing(ref.SHA256)
		blobs := filestore.Store{Dir: filepath.Join(store.root, "blobs")}
		f, err := blobs.Open(r.Context(), filestore.Ref(ref))
		if err == nil {
			defer f.Close()
			serveAcceptedCheckpointBlob(w, r, f, ref)
			return
		}
	}
	if mirror == "" {
		respond(w, nil, sharedFileStoreUnready())
		return
	}
	if err := serveFileGenerationMirror(w, r, root, mirror, destination, ref); err != nil {
		w.Header().Set("X-Myce-Error-Code", "checkpoint_mirror_unavailable")
		respond(w, nil, &HTTPError{Status: http.StatusServiceUnavailable, Code: "checkpoint_mirror_unavailable", Message: "accepted NAS checkpoint file is unavailable: " + stagingErrorName(err)})
	}
}

func serveFileGenerationMirror(w http.ResponseWriter, r *http.Request, path, name, destination string, ref FileRef) error {
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer root.Close()
	if destination != deliveryRootID(path) {
		if _, err = root.Lstat(filepath.Join(deliveryAliases, destination)); err != nil {
			return errDeliveryDestination
		}
	}
	f, err := openGenerationFile(root, name, ref)
	if err != nil {
		return err
	}
	defer f.Close()
	serveAcceptedCheckpointBlob(w, r, f, ref)
	return nil
}

func serveAcceptedCheckpointBlob(w http.ResponseWriter, r *http.Request, f *os.File, ref FileRef) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", `"`+ref.SHA256+`"`)
	// The worker verifies the downloaded size and digest before exposing
	// the generation. Serving a range does not require rereading the NAS.
	http.ServeContent(w, r, ref.SHA256, time.Time{}, f)
}
