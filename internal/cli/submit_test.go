package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestSubmitExactExtensionNotifiesOnCancellation(t *testing.T) {
	root := t.TempDir()
	extension := t.TempDir()
	t.Setenv("HOME", root)
	t.Setenv("MYCE_JOINING_FILE", "")
	t.Setenv("MYCE_NOTIFY", "other")
	q, err := myce.Open(filepath.Join(root, "queue.db"), root, myce.RealClock{}, myce.WithLoopbackReceivers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	if err := os.WriteFile(filepath.Join(extension, "extension.yaml"), []byte(`name: sample
version: '1'
purpose: Test exact extension submission.
platforms: [cpu]
kinds: [sample]
run: [sh, -c, 'exit 0']
`), 0600); err != nil {
		t.Fatal(err)
	}
	e, err := myce.ReadExtension(extension)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.AddExtension(e); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "job.yaml")
	if err := os.WriteFile(path, []byte(fmt.Sprintf(`name: exact-extension
project: example
submission_key: exact-wake
extension: sample@1
extension_digest: %s
`, e.Digest)), 0600); err != nil {
		t.Fatal(err)
	}

	api := httptest.NewServer(myce.API{Queue: q, Token: "fixture"}.Handler())
	t.Cleanup(api.Close)
	client := myce.Client{URL: api.URL, Token: "fixture"}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	type completionEvent struct {
		DeliveryID string `json:"delivery_id"`
		JobID      string `json:"job_id"`
		Status     string `json:"status"`
	}
	events := make(chan completionEvent, 2)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event completionEvent
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if event.Status != "canary" {
			select {
			case events <- event:
			default:
				t.Error("unexpected completion POST")
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(receiver.Close)
	if _, err := client.RegisterNotifyReceiver(ctx, "example", "orch", receiver.URL); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	a := CLI{Out: &out, Err: io.Discard}
	submit := func(options ...string) string {
		t.Helper()
		out.Reset()
		args := append([]string{path, "--queue", api.URL, "--token", "fixture"}, options...)
		if err := a.submit(ctx, args); err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(out.String())
	}
	id := submit("--notify", "orch")
	job, err := client.GetJob(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != "queued" || job.NotifyTarget() != "orch" {
		t.Fatalf("unexpected job state or completion target: %q, %q", job.State, job.NotifyTarget())
	}
	if _, err := client.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	queueCtx, stopQueue := context.WithCancel(ctx)
	queueDone := make(chan error, 1)
	go func() { queueDone <- q.Run(queueCtx) }()
	t.Cleanup(func() {
		stopQueue()
		if err := <-queueDone; err != nil {
			t.Error(err)
		}
	})
	select {
	case event := <-events:
		if event.JobID != id || event.Status != "cancelled" || event.DeliveryID != "job-completion/"+id {
			t.Fatalf("wrong terminal event: %v", event)
		}
	case <-ctx.Done():
		t.Fatal("no terminal event", ctx.Err())
	}
	t.Setenv("MYCE_NOTIFY", "orch")
	if again := submit(); again != id {
		t.Fatalf("same key submitted a second job: %q", again)
	}
	select {
	case event := <-events:
		t.Fatalf("unexpected second completion: %v", event)
	default:
	}
}
