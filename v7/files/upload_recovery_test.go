package files

import (
	"bytes"
	"io"
	"net/http"
	"strconv"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

func TestUploadsRecreatedAfterRenameWithExpiryMarker(t *testing.T) {
	q := newQueueSide(t)
	cases := []struct {
		name string
		data []byte
		ref  contract.FileRef
	}{
		{name: "nonempty", data: []byte("a result uploaded again after expiry")},
		{name: "empty"},
	}
	for i := range cases {
		tc := &cases[i]
		tc.ref = q.storeBytes(t, tc.data)
		if err := q.store.Remove(t.Context(), tc.ref); err != nil {
			t.Fatal(err)
		}
		if len(tc.data) == 0 {
			// POST would finish an empty upload before we could interrupt it.
			if _, err := q.store.createUpload(tc.ref); err != nil {
				t.Fatal(err)
			}
		} else if res := create(t, q, tc.ref); res.StatusCode != http.StatusCreated {
			t.Fatal(res.Status)
		}
		sha := tc.ref.SHA256
		st, err := q.store.readUpload(sha)
		if err != nil {
			t.Fatal(err)
		}
		st, err = q.store.appendUpload(st, bytes.NewReader(tc.data))
		if err != nil || st.Offset != tc.ref.SizeBytes {
			t.Fatalf("persisted %s upload: offset %d, error %v", tc.name, st.Offset, err)
		}
		// Leave the expiry marker and upload state after the rename.
		if err := localfs.RenameDurable(q.store.uploadPath(sha), q.store.blobPath(sha)); err != nil {
			t.Fatal(err)
		}
	}

	reopened, err := OpenStore(q.store.root, 0)
	if err != nil {
		t.Fatal(err)
	}
	q = serveQueueSide(t, reopened)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blob, upload := blobsPath+tc.ref.SHA256, uploadsPath+tc.ref.SHA256
			headers := map[string]string{"Tus-Resumable": tusVersion, "Content-Type": tusContent,
				"Upload-Offset": strconv.FormatInt(tc.ref.SizeBytes, 10)}
			if len(tc.data) != 0 {
				if res := rawRequest(t, q, http.MethodPatch, upload, nil, headers); res.StatusCode != http.StatusNotFound {
					t.Fatalf("retry at the end of the interrupted upload: %s", res.Status)
				}
			}
			if res := rawRequest(t, q, http.MethodGet, blob, nil, nil); res.StatusCode != http.StatusGone {
				t.Fatalf("interrupted upload exposed the expired blob: %s", res.Status)
			}
			res := create(t, q, tc.ref)
			if res.StatusCode != http.StatusCreated || len(tc.data) == 0 && res.Header.Get(verifiedHead) != tc.ref.SHA256 {
				t.Fatalf("restart the upload: %s, verified digest %q", res.Status, res.Header.Get(verifiedHead))
			}
			if len(tc.data) != 0 {
				headers["Upload-Offset"] = "0"
				if res := rawRequest(t, q, http.MethodPatch, upload, tc.data, headers); res.StatusCode != http.StatusNoContent {
					t.Fatalf("restart the upload body: %s", res.Status)
				}
			}
			got := rawRequest(t, q, http.MethodGet, blob, nil, nil)
			body, err := io.ReadAll(got.Body)
			if err != nil || got.StatusCode != http.StatusOK || !bytes.Equal(body, tc.data) {
				t.Fatalf("retrieving result: %s, %q, %v", got.Status, body, err)
			}
		})
	}
}
