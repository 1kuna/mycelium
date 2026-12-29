package files

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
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
					w.Write(data[start:dropAt(request)])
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
