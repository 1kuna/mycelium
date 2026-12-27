package files

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// A record names only an archive the store holds, and reads as missing
// once that archive is gone, so a fetcher never trusts a stale image. Each
// machine's want is kept, and none replaces a published image.
func TestEnvironmentImageRecordFollowsItsArchive(t *testing.T) {
	q := newQueueSide(t)
	share := q.t.(*transfer)
	id := strings.Repeat("a", 64)
	archive := filepath.Join(t.TempDir(), "image.tar.gz")
	writeFile(t, archive, []byte("archive bytes"))
	image := contract.EnvironmentImage{Archive: refOf([]byte("archive bytes")), Tree: strings.Repeat("b", 64), Marker: json.RawMessage(`{"key":"k"}`)}

	if err := share.PutEnvironmentImage(t.Context(), id, image); err == nil {
		t.Fatal("named an archive the store does not hold")
	}
	if _, found, err := share.GetEnvironmentImage(t.Context(), id); err != nil || found {
		t.Fatalf("unpublished image = %v, %v", found, err)
	}
	for _, machine := range []string{"b", "a", "b"} {
		if err := share.PutEnvironmentImage(t.Context(), id, contract.EnvironmentImage{WantedBy: []string{machine}}); err != nil {
			t.Fatal(err)
		}
	}
	if got, found, err := share.GetEnvironmentImage(t.Context(), id); err != nil || !found || got.Published() || !slices.Equal(got.WantedBy, []string{"a", "b"}) {
		t.Fatalf("want = %+v, %v, %v", got, found, err)
	}
	if _, err := putPath(t.Context(), q.t, archive); err != nil {
		t.Fatal(err)
	}
	if err := share.PutEnvironmentImage(t.Context(), id, image); err != nil {
		t.Fatal(err)
	}
	if err := share.PutEnvironmentImage(t.Context(), id, contract.EnvironmentImage{WantedBy: []string{"c"}}); err != nil {
		t.Fatal(err)
	}
	got, found, err := share.GetEnvironmentImage(t.Context(), id)
	if err != nil || !found || got.Archive != image.Archive || got.Tree != image.Tree || string(got.Marker) != string(image.Marker) {
		t.Fatalf("published image = %+v, %v, %v", got, found, err)
	}
	if err := q.store.Remove(t.Context(), image.Archive); err != nil {
		t.Fatal(err)
	}
	if _, found, err := share.GetEnvironmentImage(t.Context(), id); err != nil || found {
		t.Fatalf("image with an expired archive = %v, %v", found, err)
	}
	if exists, _ := exists(q.store.environmentImagePath(id)); exists {
		t.Fatal("stale pointer kept")
	}
}

// A queue too busy to answer at once has not said the image is missing: a
// lookup abandoned here cost a 539-second rebuild of a stored image.
func TestSlowEnvironmentImageLookupIsNotAMiss(t *testing.T) {
	q := newQueueSide(t)
	id := strings.Repeat("a", 64)
	want := contract.EnvironmentImage{WantedBy: []string{"a"}}
	if err := q.t.(*transfer).PutEnvironmentImage(t.Context(), id, want); err != nil {
		t.Fatal(err)
	}
	var asked atomic.Int32
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch asked.Add(1) {
		case 1:
			io.WriteString(w, "<html>starting</html>")
			return
		case 2:
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
			return
		}
		q.store.Handler().ServeHTTP(w, r)
	}))
	defer slow.Close()
	got, found, err := NewTransfer(slow.URL, "", slow.Client()).(*transfer).GetEnvironmentImage(t.Context(), id)
	if err != nil || !found || !slices.Equal(got.WantedBy, want.WantedBy) || asked.Load() != 3 {
		t.Fatalf("lookup = %+v, %v, %v after %d requests", got, found, err, asked.Load())
	}

	// A queue that keeps answering with trouble must not hold up a build.
	asked.Store(0)
	troubled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer troubled.Close()
	if _, found, err := NewTransfer(troubled.URL, "", troubled.Client()).(*transfer).GetEnvironmentImage(t.Context(), id); err == nil || found || asked.Load() != 5 {
		t.Fatalf("troubled lookup = %v, %v after %d requests", found, err, asked.Load())
	}
}
