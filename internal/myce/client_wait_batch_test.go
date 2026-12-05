package myce

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWaitJobsRecoversAcceptedReceiptVisibility(t *testing.T) {
	for _, tc := range []struct {
		name, receiptID, first, missing string
		wantReads                       int32
		succeeds                        bool
	}{
		{name: "accepted", receiptID: "fixture", missing: "job_unknown", wantReads: 2, succeeds: true},
		{name: "bare wait", missing: "job_unknown", wantReads: 1},
		{name: "different receipt", receiptID: "another", missing: "job_unknown", wantReads: 1},
		{name: "unknown route", receiptID: "fixture", missing: "route_unknown", wantReads: 1},
		{name: "observed job disappeared", receiptID: "fixture", first: "running", missing: "job_unknown", wantReads: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/wait" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				n := reads.Add(1)
				switch {
				case n == 1 && tc.first != "":
					io.WriteString(w, `{"jobs":[{"id":"fixture","state":"running","revision":1}]}`)
				case n == 1 || tc.first != "":
					w.WriteHeader(http.StatusNotFound)
					io.WriteString(w, `{"code":"`+tc.missing+`","error":"fixture unavailable"}`)
				default:
					io.WriteString(w, `{"jobs":[{"id":"fixture","state":"succeeded","revision":2}]}`)
				}
			}))
			defer server.Close()
			observe := WaitObserver{}
			if tc.receiptID != "" {
				observe.Receipt = &Job{ID: tc.receiptID, State: "running"}
			}
			client := Client{URL: server.URL, Pause: func(context.Context, time.Duration) error { return nil }}
			err := client.WaitJobs(t.Context(), nil, []string{"fixture"}, testWaitTimeout, observe)
			if (err == nil) != tc.succeeds || reads.Load() != tc.wantReads {
				t.Fatalf("wait: %v after %d requests, want %d", err, reads.Load(), tc.wantReads)
			}
		})
	}
	t.Run("completion during snapshot delivery", func(t *testing.T) {
		for _, batch := range []bool{true, false} {
			clock := &fakeClock{now: RealClock{}.Now()}
			start := clock.Now()
			deadline := start.Add(20 * time.Second)
			reads := 0
			client := Client{
				URL: "http://fixture.invalid", Clock: clock,
				Pause: func(_ context.Context, delay time.Duration) error {
					clock.Advance(delay)
					return nil
				},
				HTTP: &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
					reads++
					body := `{"id":"fixture","state":"succeeded","revision":2,"attempt":2}`
					if reads == 1 {
						body = `{"id":"fixture","state":"running","revision":1,"attempt":2}`
						// The job completes at 8s, after capture but before delivery.
						clock.Advance(12300 * time.Millisecond)
					}
					if r.URL.Path == "/api/wait" {
						var request WaitRequest
						want := 8
						if batch && reads == 1 {
							want = 20
						}
						if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Seconds != want {
							t.Errorf("batch=%t: hold = %ds, want %ds (%v)", batch, request.Seconds, want, err)
						}
						body = `{"jobs":[` + body + `]}`
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
				})},
			}
			var err error
			wantReads := 2
			if batch {
				err = client.WaitJobs(t.Context(), nil, []string{"fixture"}, 20*time.Second, WaitObserver{})
			} else {
				wantReads = 3
				_, err = client.WaitSubmitted(t.Context(), &Job{ID: "fixture", Spec: Spec{Deadline: &deadline}})
			}
			if err != nil || reads != wantReads || !clock.Now().Before(deadline) {
				t.Errorf("batch=%t: wait: %v after %d reads and %v, want %d reads before deadline",
					batch, err, reads, clock.Now().Sub(start), wantReads)
			}
		}
	})
}

func TestWaitJobsRejectsInvalidTLSAuthority(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("TLS identity failure must prevent authenticated HTTP requests")
	}))
	defer server.Close()
	const token = "synthetic-wait-fixture"
	pinned, err := (Invitation{Version: 1, Fingerprint: strings.Repeat("00", 32), Token: token}).Client(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	for name, client := range map[string]Client{
		"certificate": {URL: server.URL, Token: token},
		"pin":         pinned,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
			defer cancel()
			err := client.WaitJobs(ctx, nil, []string{"fixture"}, 0, WaitObserver{})
			if err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "tls_identity") {
				t.Fatalf("wait should report a TLS identity failure: %v (%v)", err, ctx.Err())
			}
			for _, private := range []string{token, server.URL, "x509"} {
				if strings.Contains(err.Error(), private) {
					t.Fatal("wait exposed authority diagnostics")
				}
			}
		})
	}
}
