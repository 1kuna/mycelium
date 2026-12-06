package myce

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// A verified local copy is the normal resume source. Releases that discarded
// the local blob after mirroring can still restore their accepted generation.
func serveAcceptedCheckpoint(w http.ResponseWriter, r *http.Request, store *FileStore, root, mirror, destination string, ref FileRef, ledger *transferLedger) {
	if store != nil {
		f, err := store.Open(ref)
		if err == nil || mirror == "" && !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				respond(w, nil, &HTTPError{Status: http.StatusServiceUnavailable, Code: "file_blob_unavailable", Message: "queue blob read failed"})
				return
			}
			defer f.Close()
			serveAcceptedCheckpointBlob(w, r, f, ref)
			return
		}
	}
	if mirror == "" {
		respond(w, nil, sharedFileStoreUnready())
		return
	}
	if err := serveFileGenerationMirror(w, r, root, mirror, destination, ref, ledger); err != nil {
		respond(w, nil, &HTTPError{Status: http.StatusServiceUnavailable, Code: "checkpoint_mirror_unavailable", Message: "accepted NAS checkpoint file is unavailable: " + stagingErrorName(err)})
	}
}

func serveFileGenerationMirror(w http.ResponseWriter, r *http.Request, path, name, destination string, ref FileRef, ledger *transferLedger) error {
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
	if ledger != nil && r.Method != http.MethodHead {
		out := &transferResponse{ResponseWriter: w}
		serveAcceptedCheckpointBlob(out, r, f, ref)
		if out.status == http.StatusOK || out.status == http.StatusPartialContent {
			ledger.record(transferRecord{Kind: "checkpoint", Via: "nas", Dir: "in", Bytes: out.n})
		}
		return nil
	}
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
