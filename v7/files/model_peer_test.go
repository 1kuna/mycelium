package files

import (
	"bytes"
	"context"
	"crypto/tls"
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
	}{
		{"HTTP1", false, false},
		{"HTTP2", true, false},
		{"changed suffix", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var ranges []string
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
				first := len(ranges) == 1
				mu.Unlock()
				if first {
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
					w.Write(data[:offset])
					w.(http.Flusher).Flush()
					panic(http.ErrAbortHandler)
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, len(data)-1, len(data)))
				w.WriteHeader(http.StatusPartialContent)
				suffix := bytes.Clone(data[offset:])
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
			path, _, err := s.model(t.Context(), m, t.TempDir(), false)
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
			if !slices.Equal(ranges, []string{"", fmt.Sprintf("bytes=%d-", offset)}) {
				t.Fatalf("requested ranges: %v", ranges)
			}
			t.Logf("cut at %d of %d bytes, requests %q", offset, len(data), ranges)
		})
	}
}

func TestPublicModelPeer(t *testing.T) {
	const config = "small model configuration"
	weights := pattern(120_000)
	want := map[string]contract.FileRef{"config.json": refOf([]byte(config)), "weights": refOf(weights)}
	model := contract.ModelSnapshot{Repo: "org/model", Revision: strings.Repeat("a", 40)}
	var mode atomic.Int32
	var hubBytes atomic.Int64
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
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
			receiver := open()
			stage(receiver)
			if got := receiver.moved.peer.Load(); got != tc.peer || hubBytes.Load() != tc.hub {
				t.Fatalf("peer bytes %d (want %d), hub bytes %d (want %d)", got, tc.peer, hubBytes.Load(), tc.hub)
			}
			if tc.mode == 2 || tc.mode == 3 {
				id := filepath.Base(contract.ModelKey(model))
				if _, err := os.Stat(modelReceipt(receiver.root, id)); !os.IsNotExist(err) {
					t.Fatalf("restricted model receipt: %v", err)
				}
			}
		})
	}
	t.Run("sender denies a formerly public model", func(t *testing.T) {
		mode.Store(2)
		endpoint := peer.Endpoint()
		req := httptest.NewRequest(http.MethodGet, peerModelsPath+filepath.Base(contract.ModelKey(model))+"?name=weights", nil)
		req.Header.Set("Authorization", "Bearer "+endpoint.PublicModelKey)
		req.SetPathValue("id", filepath.Base(contract.ModelKey(model)))
		w := httptest.NewRecorder()
		peer.serveModel(w, req)
		if w.Code != http.StatusNotFound || w.Body.Len() != 0 {
			t.Fatalf("formerly public model response: HTTP %d, %d bytes", w.Code, w.Body.Len())
		}
	})

}

func TestModelSlowOrInterruptedPeer(t *testing.T) {
	const cut = 90_000
	model := contract.ModelSnapshot{Repo: "org/model", Revision: strings.Repeat("a", 40)}
	for _, tc := range []string{"slow", "slow despite hub setup time", "drop", "cancel", "bad prefix"} {
		t.Run(tc, func(t *testing.T) {
			data := pattern(100_000)
			if tc == "slow despite hub setup time" {
				data = pattern(2_000_000)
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
				if tc == "slow despite hub setup time" {
					select {
					case <-r.Context().Done():
						return
					case <-time.After(250 * time.Millisecond):
					}
				}
				http.ServeContent(w, r, "weights", time.Time{}, bytes.NewReader(data))
			}))
			defer hub.Close()
			cert, pin, err := sessionCertificate()
			if err != nil {
				t.Fatal(err)
			}
			peer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.Header().Set("ETag", `"`+ref.SHA256+`"`)
				flush := w.(http.Flusher)
				if strings.HasPrefix(tc, "slow") {
					period, chunk := 100*time.Millisecond, 1
					if tc == "slow despite hub setup time" {
						period, chunk = 20*time.Millisecond, 16<<10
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
			peer.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
			peer.StartTLS()
			defer peer.Close()

			q := newQueueSide(t)
			q.store.index.report(contract.Holdings{Machine: "peer", Session: "fixture", Version: emptyHoldings,
				Peer: &contract.PeerEndpoint{Port: portOf(t, peer.URL), Pin: pin, PublicModelKey: "fixture"}}, "127.0.0.1")
			s := NewStager(t.TempDir(), "", q.t, nil, WithHub(hub.URL, "", hub.Client()))
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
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
			case "slow", "slow despite hub setup time":
				got := s.moved.peer.Load()
				sample := s.moved.hub.Load() - (ref.SizeBytes - got)
				if got <= 0 || sample <= 0 || len(ranges) != 2 || ranges[1] != fmt.Sprintf("bytes=%d-", got) {
					t.Fatalf("peer landed %d bytes, origin sampled %d bytes, ranges %q", got, sample, ranges)
				}
				if tc == "slow" && sample > 16<<10 {
					t.Fatalf("peer landed %d bytes, origin sampled %d bytes, ranges %q", got, sample, ranges)
				}
			case "bad prefix":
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
