package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type clientTestTransport func(*http.Request) (*http.Response, error)

func (f clientTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientKeepsMissingJobCode(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(404)
		io.WriteString(w, `{"code":"job_unknown","error":"job is unknown"}`)
	}))
	defer server.Close()
	_, err := Client{URL: server.URL}.GetJob(context.Background(), "job")
	var api *HTTPError
	if !errors.As(err, &api) || api.Status != 404 || api.Code != "job_unknown" {
		t.Fatalf("lost missing-job error: %v", err)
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

// DownloadResult resolves the accepted current attempt from the queue, rather
// than trusting an output reference supplied by a caller or stale worker.
func (c Client) DownloadResult(ctx context.Context, id, name, dest string) error {
	j, err := c.GetJob(ctx, id)
	if err != nil {
		return err
	}
	if j.FilesExpired {
		return resultExpired()
	}
	ref, ok := j.OutputRefs[name]
	if j.State != "succeeded" {
		return &HTTPError{Status: 409, Code: "request_stale", Message: fmt.Sprintf("job is %s, no accepted result", j.State)}
	}
	if !ok {
		return &HTTPError{Status: 404, Code: "artifact_unknown", Message: "accepted artifact not found"}
	}
	return c.DownloadFileAtomically(ctx, ref, dest)
}
