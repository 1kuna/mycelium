package files

import (
	"bytes"
	"io"
	"net/http"
	"strconv"
	"testing"

	"mycelium/v7/localfs"
)

func TestUploadResumesAfterRenameWithExpiryMarker(t *testing.T) {
	root := t.TempDir()
	store, err := OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	q := serveQueueSide(t, store)
	data := []byte("a result uploaded again after expiry")
	ref := q.storeBytes(t, data)
	if err := store.Remove(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	st, err := store.readUpload(ref.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	st, err = store.appendUpload(st, bytes.NewReader(data))
	if err != nil || st.Offset != ref.SizeBytes {
		t.Fatalf("persisted upload: offset %d, error %v", st.Offset, err)
	}
	// Persist the rename but leave the expiry marker and upload state,
	// as they would be after an interruption at this step of install.
	if err := localfs.RenameDurable(store.uploadPath(ref.SHA256), store.blobPath(ref.SHA256)); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	q = serveQueueSide(t, reopened)
	url := uploadsPath + ref.SHA256
	headers := map[string]string{"Tus-Resumable": tusVersion, "Content-Type": tusContent,
		"Upload-Offset": strconv.FormatInt(ref.SizeBytes, 10)}
	if res := rawRequest(t, q, http.MethodPatch, url, nil, headers); res.StatusCode != http.StatusNotFound {
		t.Fatalf("retry at the end of the interrupted upload: %s", res.Status)
	}
	if res := rawRequest(t, q, http.MethodGet, blobsPath+ref.SHA256, nil, nil); res.StatusCode != http.StatusGone {
		t.Fatalf("interrupted upload exposed the expired blob: %s", res.Status)
	}
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated {
		t.Fatal(res.Status)
	}
	headers["Upload-Offset"] = "0"
	if res := rawRequest(t, q, http.MethodPatch, url, data, headers); res.StatusCode != http.StatusNoContent {
		t.Fatalf("restart the upload: %s", res.Status)
	}
	got := rawRequest(t, q, http.MethodGet, blobsPath+ref.SHA256, nil, nil)
	body, err := io.ReadAll(got.Body)
	if err != nil || got.StatusCode != http.StatusOK || !bytes.Equal(body, data) {
		t.Fatalf("retrieving result: %s, %q, %v", got.Status, body, err)
	}
}

func TestEmptyUploadRecreatedAfterRenameWithExpiryMarker(t *testing.T) {
	root := t.TempDir()
	store, err := OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	q := serveQueueSide(t, store)
	ref := q.storeBytes(t, nil)
	if err := store.Remove(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	if _, err := store.createUpload(ref, func() uploadKind { return uploadOrdinary }); err != nil {
		t.Fatal(err)
	}
	st, err := store.readUpload(ref.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.appendUpload(st, http.NoBody); err != nil {
		t.Fatal(err)
	}
	if err := localfs.RenameDurable(store.uploadPath(ref.SHA256), store.blobPath(ref.SHA256)); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	q = serveQueueSide(t, reopened)
	url := blobsPath + ref.SHA256
	if res := rawRequest(t, q, http.MethodGet, url, nil, nil); res.StatusCode != http.StatusGone {
		t.Fatalf("interrupted upload exposed the expired blob: %s", res.Status)
	}
	if res := create(t, q, ref); res.StatusCode != http.StatusCreated || res.Header.Get(verifiedHead) != ref.SHA256 {
		t.Fatalf("restart the empty upload: %s, verified digest %q", res.Status, res.Header.Get(verifiedHead))
	}
	got := rawRequest(t, q, http.MethodGet, url, nil, nil)
	body, err := io.ReadAll(got.Body)
	if err != nil || got.StatusCode != http.StatusOK || len(body) != 0 {
		t.Fatalf("retrieving empty result: %s, %q, %v", got.Status, body, err)
	}
}
