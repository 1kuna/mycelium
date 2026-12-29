package files

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestModelRetriesDroppedConnection(t *testing.T) {
	data := pattern(100_000)
	offset := len(data) * 9 / 10
	ref := refOf(data)
	m := contract.ModelSnapshot{Repo: "org/model", Revision: strings.Repeat("a", 40)}
	for _, tc := range []struct {
		name        string
		h2, changed bool
		drops       int
		tiny        bool
	}{
		{"HTTP1", false, false, 1, false},
		{"HTTP2", true, false, 1, false},
		{"changed suffix", false, true, 1, false},
		{"repeated drops", true, false, 4, false},
		{"tiny drops", true, false, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var ranges []string
			var requests []time.Time
			var progress ModelProgress
			dropAt := func(i int) int {
				if tc.tiny {
					return i
				}
				return offset * i / tc.drops
			}
			hub := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if (r.ProtoMajor == 2) != tc.h2 {
					t.Errorf("unexpected protocol %s", r.Proto)
				}
				if strings.HasPrefix(r.URL.Path, "/api/") {
					fmt.Fprintf(w, `{"sha":%q,"siblings":[{"rfilename":"weights","lfs":{"size":%d,"sha256":%q}}]}`, m.Revision, ref.SizeBytes, ref.SHA256)
					return
				}
				mu.Lock()
				ranges = append(ranges, r.Header.Get("Range"))
				request := len(ranges)
				requests = append(requests, time.Now())
				start := dropAt(request - 1)
				mu.Unlock()
				w.Header().Set("Content-Length", strconv.Itoa(len(data)-start))
				if start > 0 {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(data)-1, len(data)))
					w.WriteHeader(http.StatusPartialContent)
				}
				if request <= tc.drops {
					w.Write(data[start : offset*request/tc.drops])
					w.(http.Flusher).Flush()
					if tc.tiny {
						// An HTTP/2 reset can overtake a tiny body on the client.
						// Cut the stream once staging has actually saved the byte.
						var report contract.InputFetch
						progress.Report(&report)
						for report.Done < uint64(dropAt(request)) {
							select {
							case <-r.Context().Done():
								return
							case <-time.After(time.Millisecond):
								progress.Report(&report)
							}
						}
					}
					panic(http.ErrAbortHandler)
				}
				suffix := bytes.Clone(data[start:])
				if tc.changed {
					suffix[0] ^= 1
				}
				w.Write(suffix)
			}))
			if tc.h2 {
				hub.EnableHTTP2 = true
				hub.StartTLS()
			} else {
				hub.Start()
			}
			defer hub.Close()
			s := NewStager(t.TempDir(), "", nil, nil, WithHub(hub.URL, "", hub.Client()))
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			path, _, err := s.model(progress.Track(ctx), m, t.TempDir(), false)
			if tc.changed {
				if cause, _ := CauseOf(err); cause.Code != "model_snapshot_mismatch" || len(s.Cached()) != 0 {
					t.Fatalf("changed response published or unexpected error: %v, %v", s.Cached(), err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if got, err := hashFile(filepath.Join(path, "weights")); err != nil || got != ref {
					t.Fatalf("wrong result: %+v, %v", got, err)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			want := []string{""}
			for i := 1; i <= tc.drops; i++ {
				want = append(want, fmt.Sprintf("bytes=%d-", dropAt(i)))
			}
			if !slices.Equal(ranges, want) {
				t.Fatalf("requested ranges: %v", ranges)
			}
			if tc.tiny {
				for i := 1; i < len(requests); i++ {
					if got, minimum := requests[i].Sub(requests[i-1]), recoveryPeriod<<(i-1); got < minimum {
						t.Fatalf("tiny fragment retry %d took %s, want at least %s", i, got, minimum)
					}
				}
			}
			t.Logf("cut at %d of %d bytes, requests %q", dropAt(tc.drops), len(data), ranges)
		})
	}
}

func TestPublicModelPeer(t *testing.T) {
	const config = "small model configuration"
	weights := pattern(120_000)
	want := map[string]contract.FileRef{"config.json": refOf([]byte(config)), "weights": refOf(weights)}
	model := contract.ModelSnapshot{Repo: "org/model", Revision: strings.Repeat("a", 40)}
	var mode atomic.Int32
	var hubBytes, hubListings atomic.Int64
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			hubListings.Add(1)
			// Simulate a hub that allows metadata only with a token.
			if mode.Load() == 3 && r.Header.Get("Authorization") == "" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprintf(w, `{"sha":%q,"private":false,"gated":%v,"siblings":[{"rfilename":"config.json","size":%d,"blobId":%q},{"rfilename":"weights","lfs":{"size":%d,"sha256":%q}}]}`,
				model.Revision, mode.Load() == 2, len(config), gitBlob(config), len(weights), want["weights"].SHA256)
			return
		}
		if mode.Load() == 1 {
			t.Error("verified peer hit fetched payload from the hub")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		file := weights
		if strings.HasSuffix(r.URL.Path, "/config.json") {
			file = []byte(config)
		}
		n, _ := w.Write(file)
		hubBytes.Add(int64(n))
	}))
	defer hub.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeFile(t, tokenFile, []byte("fixture"))
	q := newQueueSide(t)
	open := func() *Stager {
		return NewStager(t.TempDir(), "", NewTransfer(q.srv.URL, "secret-token", q.srv.Client()), nil, WithHub(hub.URL, tokenFile, hub.Client()))
	}
	stage := func(s *Stager) string {
		t.Helper()
		path, _, err := s.model(t.Context(), model, t.TempDir(), false)
		if err != nil {
			t.Fatal(err)
		}
		for name, ref := range want {
			if got, err := hashFile(filepath.Join(path, name)); err != nil || got != ref {
				t.Fatalf("%s: got %+v, %v", name, got, err)
			}
		}
		return path
	}
	first := open()
	path := stage(first)
	peer, err := servePeers(first.root, first.moved, first)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	r := reporter{base: q.srv.URL, token: "secret-token", hc: q.srv.Client(), dir: filepath.Join(first.root, "files"), moved: first.moved,
		report: contract.Holdings{Machine: "source", Session: "s", Peer: peer.Endpoint()}}
	total := int64(len(config) + len(weights))
	for _, tc := range []struct {
		name      string
		mode      int32
		peer, hub int64
	}{
		{"public", 1, total, 0},
		{"gated", 2, 0, total},
		{"anonymous metadata unavailable", 3, 0, total},
		{"corrupt peer file", 0, int64(len(config)), total},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode.Store(tc.mode)
			if tc.name == "corrupt peer file" {
				configPath := filepath.Join(path, "config.json")
				if err := os.Remove(configPath); err != nil {
					t.Fatal(err)
				}
				writeFile(t, configPath, bytes.Repeat([]byte("!"), len(config)))
			}
			if _, err := r.once(t.Context()); err != nil {
				t.Fatal(err)
			}
			hubBytes.Store(0)
			hubListings.Store(0)
			receiver := open()
			stage(receiver)
			if got := receiver.moved.peer.Load(); got != tc.peer || hubBytes.Load() != tc.hub {
				t.Fatalf("peer bytes %d (want %d), hub bytes %d (want %d)", got, tc.peer, hubBytes.Load(), tc.hub)
			}
			if tc.mode == 1 && hubListings.Load() != 2 {
				t.Fatalf("wanted one anonymous listing from each worker, got %d", hubListings.Load())
			}
			if tc.mode == 2 || tc.mode == 3 {
				id := filepath.Base(contract.ModelKey(model))
				if _, err := os.Stat(modelReceipt(receiver.root, id)); !os.IsNotExist(err) {
					t.Fatalf("restricted model receipt: %v", err)
				}
			}
		})
	}
	requestPeer := func(method, name string) *httptest.ResponseRecorder {
		id := filepath.Base(contract.ModelKey(model))
		req := httptest.NewRequest(method, peerModelsPath+id+"?name="+name, nil)
		req.Header.Set("Authorization", "Bearer "+peer.Endpoint().PublicModelKey)
		req.SetPathValue("id", id)
		w := httptest.NewRecorder()
		peer.serveModel(w, req)
		return w
	}
	t.Run("sender reads replacement receipt", func(t *testing.T) {
		if w := requestPeer(http.MethodGet, "weights"); w.Code != http.StatusOK {
			t.Fatalf("initial receipt: HTTP %d", w.Code)
		}
		sharing := modelSharing{receipt: modelReceipt(first.root, filepath.Base(contract.ModelKey(model)))}
		sharing.publish(model, map[string]contract.FileRef{"config.json": want["config.json"]})
		if w := requestPeer(http.MethodGet, "weights"); w.Code != http.StatusNotFound || w.Body.Len() != 0 {
			t.Fatalf("file absent from replacement receipt: HTTP %d, %d bytes", w.Code, w.Body.Len())
		}
		sharing.publish(model, want)
	})
	t.Run("sender denies a formerly public model", func(t *testing.T) {
		mode.Store(2)
		for _, method := range []string{http.MethodHead, http.MethodGet} {
			w := requestPeer(method, "weights")
			if w.Code != http.StatusNotFound || w.Body.Len() != 0 {
				t.Fatalf("formerly public model response: HTTP %d, %d bytes", w.Code, w.Body.Len())
			}
		}
	})

}

func TestModelSlowOrInterruptedPeer(t *testing.T) {
	const cut = 90_000
	model := contract.ModelSnapshot{Repo: "org/model", Revision: strings.Repeat("a", 40)}
	for _, tc := range []string{"slow", "hub burst", "drop", "cancel", "bad prefix", "cancel bad prefix"} {
		t.Run(tc, func(t *testing.T) {
			data := pattern(100_000)
			if tc == "hub burst" {
				data = pattern(24_000_000)
			}
			ref := refOf(data)
			var mu sync.Mutex
			var ranges []string
			hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/api/") {
					fmt.Fprintf(w, `{"sha":%q,"private":false,"gated":false,"siblings":[{"rfilename":"weights","lfs":{"size":%d,"sha256":%q}}]}`, model.Revision, ref.SizeBytes, ref.SHA256)
					return
				}
				mu.Lock()
				ranges = append(ranges, r.Header.Get("Range"))
				mu.Unlock()

				http.ServeContent(w, r, "weights", time.Time{}, bytes.NewReader(data))
			}))
			defer hub.Close()
			q := newQueueSide(t)
			modelTestPeer(t, q, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.Header().Set("ETag", `"`+ref.SHA256+`"`)
				flush := w.(http.Flusher)
				if tc == "slow" || tc == "hub burst" {
					period, chunk := 100*time.Millisecond, 1
					if tc == "hub burst" {
						period, chunk = 2*time.Millisecond, 32<<10
					}
					tick := time.NewTicker(period)
					defer tick.Stop()
					for at := 0; at < len(data); at += chunk {
						select {
						case <-r.Context().Done():
							return
						case <-tick.C:
						}
						if _, err := w.Write(data[at:min(at+chunk, len(data))]); err != nil {
							return
						}
						flush.Flush()
					}
					return
				}
				prefix := bytes.Clone(data[:cut])
				if strings.Contains(tc, "bad prefix") {
					prefix[0] ^= 1
				}
				w.Write(prefix)
				flush.Flush()
				if strings.HasPrefix(tc, "cancel") {
					<-r.Context().Done()
					return
				}
				panic(http.ErrAbortHandler)
			}))
			s := NewStager(t.TempDir(), "", q.t, nil, WithHub(hub.URL, "", hub.Client()))
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			work := t.TempDir()
			if strings.HasPrefix(tc, "cancel") {
				var progress ModelProgress
				done := make(chan error, 1)
				go func() {
					_, _, err := s.model(progress.Track(ctx), model, work, false)
					done <- err
				}()
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				for {
					var report contract.InputFetch
					progress.Report(&report)
					if report.Done == cut {
						break
					}
					select {
					case err := <-done:
						t.Fatalf("staging stopped before cancellation: %v", err)
					case <-ctx.Done():
						t.Fatal("the peer did not deliver the prefix")
					case <-tick.C:
					}
				}
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled copy returned %v", err)
				}
				ctx = t.Context()
			}
			path, _, err := s.model(ctx, model, work, false)
			if err != nil {
				t.Fatalf("origin didn't finish the copy: %v", err)
			}
			if got, err := hashFile(filepath.Join(path, "weights")); err != nil || got != ref {
				t.Fatalf("wrong result: %+v, %v", got, err)
			}
			mu.Lock()
			defer mu.Unlock()
			switch tc {
			case "slow":
				got := s.moved.peer.Load()
				if got <= 0 || !slices.Equal(ranges, []string{fmt.Sprintf("bytes=%d-", got)}) {
					t.Fatalf("peer landed %d bytes, origin ranges %q", got, ranges)
				}
			case "hub burst":
				if len(ranges) != 0 || s.moved.peer.Load() != ref.SizeBytes {
					t.Fatalf("healthy peer fetched %d bytes, origin ranges %q", s.moved.peer.Load(), ranges)
				}
			case "bad prefix", "cancel bad prefix":
				if !slices.Equal(ranges, []string{"bytes=90000-", ""}) {
					t.Fatalf("wrong recovery ranges %q", ranges)
				}
			default:
				if !slices.Equal(ranges, []string{"bytes=90000-"}) {
					t.Fatalf("origin should only fetch the suffix: %q", ranges)
				}
			}
		})
	}
}

func TestModelPeerManySmallFiles(t *testing.T) {
	const count = 260
	small, weights := strings.Repeat("x", 1024), strings.Repeat("w", 100_000)
	model := contract.ModelSnapshot{Repo: "org/model", Revision: strings.Repeat("a", 40)}
	listing := modelListing{SHA: model.Revision, Private: new(false), Gated: false}
	for i := range count {
		listing.Siblings = append(listing.Siblings, sibling{Name: fmt.Sprintf("config-%03d", i), Size: int64(len(small)), BlobID: gitBlob(small)})
	}
	listing.Siblings = append(listing.Siblings, sibling{Name: "weights", Size: int64(len(weights)), BlobID: gitBlob(weights)})
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			_ = json.NewEncoder(w).Encode(listing)
			return
		}
		t.Error("healthy peer fell back to hub payload")
		w.WriteHeader(http.StatusNotFound)
	}))
	defer hub.Close()
	smallRef, weightsRef := refOf([]byte(small)), refOf([]byte(weights))
	q := newQueueSide(t)
	modelTestPeer(t, q, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			return
		}
		if r.URL.Query().Get("name") == "weights" {
			w.Header().Set("ETag", `"`+weightsRef.SHA256+`"`)
			http.ServeContent(w, r, "weights", time.Time{}, strings.NewReader(weights))
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(20 * time.Millisecond):
		}
		w.Header().Set("ETag", `"`+smallRef.SHA256+`"`)
		_, _ = w.Write([]byte(small))
	}))
	stager := NewStager(t.TempDir(), "", q.t, nil, WithHub(hub.URL, "", hub.Client()))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path, _, err := stager.model(ctx, model, t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := hashFile(filepath.Join(path, "weights")); err != nil || got != weightsRef {
		t.Fatalf("wrong weights: %+v, %v", got, err)
	}
	if got, want := stager.moved.peer.Load(), int64(count*len(small)+len(weights)); got != want {
		t.Fatalf("peer sent %d of %d bytes", got, want)
	}
}

func modelTestPeer(t *testing.T, q *queueSide, handler http.Handler) {
	t.Helper()
	cert, pin, err := sessionCertificate()
	if err != nil {
		t.Fatal(err)
	}
	peer := httptest.NewUnstartedServer(handler)
	peer.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	peer.StartTLS()
	t.Cleanup(peer.Close)
	q.store.index.report(contract.Holdings{Machine: "peer", Session: "fixture", Version: emptyHoldings,
		Peer: &contract.PeerEndpoint{Port: portOf(t, peer.URL), Pin: pin, PublicModelKey: "fixture"}}, "127.0.0.1")
}

// The ordinary suite uses local servers. Run this separately to verify
// the real hub's pinned metadata, redirects and public peer cache.
func TestPublicModelFromHuggingFace(t *testing.T) {
	if os.Getenv("MYCE_TEST_PUBLIC_MODEL") != "1" {
		t.Skip("set MYCE_TEST_PUBLIC_MODEL=1 for the small public hub snapshot")
	}
	m := contract.ModelSnapshot{Repo: "sshleifer/tiny-gpt2", Revision: "5f91d94bd9cd7190a9f3216ff93cd1dd95f2c7be",
		Files: []string{"config.json", "flax_model.msgpack"}}
	q := newQueueSide(t)
	var denyHubPayload atomic.Bool
	hc := &http.Client{Transport: rivalTransport(func(req *http.Request) (*http.Response, error) {
		if denyHubPayload.Load() && !strings.HasPrefix(req.URL.Path, "/api/") {
			return nil, fmt.Errorf("peer hit asked the hub for model bytes")
		}
		return http.DefaultTransport.RoundTrip(req)
	})}
	open := func() *Stager {
		return NewStager(t.TempDir(), "", NewTransfer(q.srv.URL, "secret-token", q.srv.Client()), nil, WithHub(defaultHub, "", hc))
	}
	run := func(s *Stager) string {
		t.Helper()
		path, _, err := s.model(t.Context(), m, t.TempDir(), false)
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	first := open()
	original := run(first)
	peer, err := servePeers(first.root, first.moved, first)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	r := reporter{base: q.srv.URL, token: "secret-token", hc: q.srv.Client(), dir: filepath.Join(first.root, "files"), moved: first.moved,
		report: contract.Holdings{Machine: "source", Session: "source", Peer: peer.Endpoint()}}
	if _, err := r.once(t.Context()); err != nil {
		t.Fatal(err)
	}
	denyHubPayload.Store(true)
	second := open()
	copy := run(second)
	var total int64
	for _, name := range m.Files {
		want, err := hashFile(filepath.Join(original, name))
		if err != nil {
			t.Fatal(err)
		}
		got, err := hashFile(filepath.Join(copy, name))
		if err != nil || got != want {
			t.Fatalf("%s: got %+v, want %+v: %v", name, got, want, err)
		}
		total += got.SizeBytes
	}
	if second.moved.peer.Load() != total || second.moved.hub.Load() != 0 {
		t.Fatalf("peer %d, hub %d, want %d and 0", second.moved.peer.Load(), second.moved.hub.Load(), total)
	}
	t.Logf("%s: verified and copied %d bytes from the peer, no hub payload", m.Repo, total)
}
