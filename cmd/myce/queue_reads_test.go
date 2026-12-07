package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"mycelium/internal/myce"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCLIQueueReadsRecover(t *testing.T) {
	const status = `{"hyphas":[],"jobs":[]}`
	const partialStatus = `{"hyphas":[],"jobs":[`
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("ok")))
	for _, tc := range []struct {
		name, method, path string
		args               []string
	}{
		{"portability", http.MethodPost, "/api/portability", []string{"portability", "--json"}},
		{"blob", http.MethodGet, "/api/files/blobs/" + digest, []string{"file", "get", "--size-bytes", "2"}},
		{"blob body", http.MethodGet, "/api/files/blobs/" + digest, []string{"file", "get", "--size-bytes", "2"}},
		{"stream", http.MethodGet, "/api/status", []string{"status", "--json", "--sections", "jobs"}},
		{"partial stream", http.MethodGet, "/api/status", []string{"status", "--json", "--sections", "jobs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != tc.method || r.URL.Path != tc.path {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				if calls.Add(1) == 1 {
					switch tc.name {
					case "stream", "partial stream":
						w.Header().Set("Content-Length", "1024")
						w.WriteHeader(http.StatusOK)
						if tc.name == "partial stream" {
							fmt.Fprint(w, partialStatus)
						}
						return
					case "blob body":
						w.Header().Set("ETag", fmt.Sprintf("%q", digest))
						w.Header().Set("Content-Length", "2")
						fmt.Fprint(w, "o")
						return
					}
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprint(w, `{"code":"internal","error":"fixture"}`)
					return
				}
				switch tc.name {
				case "portability":
					fmt.Fprint(w, `{"inventory":"fixture","targets":[]}`)
				case "blob":
					w.Header().Set("ETag", fmt.Sprintf("%q", digest))
					fmt.Fprint(w, "ok")
				case "blob body":
					if got := r.Header.Get("Range"); got != "bytes=1-" {
						t.Errorf("resume range = %q", got)
					}
					w.Header().Set("ETag", fmt.Sprintf("%q", digest))
					w.Header().Set("Content-Range", "bytes 1-1/2")
					w.WriteHeader(http.StatusPartialContent)
					fmt.Fprint(w, "k")
				case "stream":
					fmt.Fprint(w, status)
				}
			}))
			t.Cleanup(server.Close)
			args := append(tc.args, "--queue", server.URL, "--token", "fixture")
			dest := filepath.Join(t.TempDir(), "result")
			if tc.args[0] == "file" {
				args = append(args, digest, dest)
			}
			out, _, err := captureUsageOutput(t, args)
			if tc.name == "partial stream" {
				if err == nil || !strings.Contains(err.Error(), "unexpected EOF") || out != partialStatus || calls.Load() != 1 {
					t.Fatalf("requests = %d, stdout = %q, error = %v", calls.Load(), out, err)
				}
				return
			}
			if err != nil || calls.Load() != 2 {
				t.Fatalf("requests = %d, stdout = %q, error = %v", calls.Load(), out, err)
			}
			switch tc.name {
			case "portability":
				if !json.Valid([]byte(out)) || !strings.Contains(out, `"fixture"`) {
					t.Fatalf("portability report = %q", out)
				}
			case "blob", "blob body":
				data, err := os.ReadFile(dest)
				if err != nil || string(data) != "ok" {
					t.Fatalf("download = %q (%v)", data, err)
				}
			case "stream":
				if out != status {
					t.Fatalf("status stream = %q", out)
				}
			}
		})
	}
}

func TestFilePutScopesOnlyNamedProjects(t *testing.T) {
	file := filepath.Join(t.TempDir(), "plain.txt")
	requireNoError(t, os.WriteFile(file, []byte("ok"), 0600))
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("ok")))
	var claims atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /api/files/input-claims":
			claims.Add(1)
			var scope struct{ Project string }
			if err := json.NewDecoder(r.Body).Decode(&scope); err != nil || scope.Project != "review" {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(w, `{"code":"job_spec_invalid"}`)
				return
			}
			fmt.Fprint(w, `{"id":"fixture-claim"}`)
		case "HEAD /api/files/blobs/" + digest:
			w.Header().Set("ETag", fmt.Sprintf("%q", digest))
			w.Header().Set("Content-Length", "2")
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	for _, flags := range [][]string{nil, {"--project", "review"}} {
		args := append([]string{"file", "put", "--queue", server.URL, "--token", "fixture"}, flags...)
		out, _, err := captureUsageOutput(t, append(args, file))
		if err != nil || !strings.Contains(out, digest) {
			t.Fatalf("file put %v = %q (%v)", flags, out, err)
		}
	}
	if claims.Load() != 1 {
		t.Fatalf("claims = %d, want one for the named project", claims.Load())
	}
}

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

	submit := func(options ...string) string {
		t.Helper()
		out, _, err := captureUsageOutput(t, append([]string{"submit", path, "--queue", api.URL, "--token", "fixture"}, options...))
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(out)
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

// Local paths never escape the folder the caller chose: an input symlink
// can't upload a file outside --files-from, and a symlinked result parent
// can't redirect a download outside --out.
func TestLocalFilesStayUnderSelectedRoots(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/jobs/job" {
			t.Errorf("escaping path reached the queue: %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		json.NewEncoder(w).Encode(myce.Job{ID: "job", State: "succeeded",
			OutputRefs: myce.FileManifest{"nested/out.txt": {SHA256: strings.Repeat("a", 64), SizeBytes: 1}}})
	}))
	defer server.Close()
	parent := t.TempDir()
	inputs, outside := filepath.Join(parent, "inputs"), filepath.Join(parent, "outside")
	requireNoError(t, os.Mkdir(inputs, 0700))
	requireNoError(t, os.Mkdir(outside, 0700))
	requireNoError(t, os.WriteFile(filepath.Join(outside, "out.txt"), []byte("outside"), 0600))
	requireNoError(t, os.Symlink("../outside/out.txt", filepath.Join(inputs, "selected")))
	spec := filepath.Join(parent, "job.yaml")
	requireNoError(t, os.WriteFile(spec, []byte("name: escape\nproject: p\nrun: {command: [cat, payload]}\ninputs: {payload: selected}\n"), 0600))
	auth := []string{"--queue", server.URL, "--token", "fixture"}
	if _, _, err := captureUsageOutput(t, append([]string{"submit", spec, "--files-from", inputs}, auth...)); err == nil || !strings.Contains(err.Error(), "escapes files-from folder") {
		t.Fatalf("submit uploaded a file outside --files-from: %v", err)
	}
	requireNoError(t, os.Symlink(outside, filepath.Join(inputs, "nested")))
	if _, _, err := captureUsageOutput(t, append([]string{"result", "job", "--out", inputs}, auth...)); err == nil || !strings.Contains(err.Error(), "directory") {
		t.Fatalf("result used a symlinked parent: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(outside, "out.txt")); err != nil || string(got) != "outside" {
		t.Fatalf("result changed bytes outside --out: %q (%v)", got, err)
	}
}
