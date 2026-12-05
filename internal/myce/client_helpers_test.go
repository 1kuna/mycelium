package myce

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type clientTestTransport func(*http.Request) (*http.Response, error)

func (f clientTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientJobReplyOldQueue(t *testing.T) {
	for _, body := range []string{"404 page not found", `{"code":"job_unknown","error":"job is unknown"}`} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(404)
				io.WriteString(w, body)
			}))
			defer server.Close()
			c := Client{URL: server.URL}
			for _, read := range []func(context.Context, string) (*Job, error){c.GetJob, func(ctx context.Context, id string) (*Job, error) { return c.Wait(ctx, id) }} {
				_, err := read(context.Background(), "job")
				var api *HTTPError
				if !errors.As(err, &api) || api.Status != 404 {
					t.Fatalf("expected typed 404, got %v", err)
				}
				if strings.Contains(body, "job_unknown") {
					if api.Code != "job_unknown" {
						t.Fatalf("lost missing-job error: %v", err)
					}
				} else if api.Code != "queue_upgrade_required" || !strings.Contains(err.Error(), "queue too old for this client; upgrade the queue first") {
					t.Fatalf("unclear old queue error: %v", err)
				}
			}
		})
	}
}

func TestClientEmptyJobReplyIsInvalid(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	c := Client{URL: server.URL, Pause: func(context.Context, time.Duration) error {
		t.Error("retried an empty job reply")
		return context.Canceled
	}}
	_, err := c.GetJob(t.Context(), "job")
	var api *HTTPError
	if !errors.As(err, &api) || api.Code != "job_reply_invalid" {
		t.Fatalf("expected typed invalid job reply, got %v", err)
	}
}
