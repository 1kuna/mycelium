package cli

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunWaitRecoversAcceptedReads(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("MYCE_JOINING_FILE", "")
	t.Setenv("MYCE_NOTIFY", "")
	for _, tc := range []struct {
		name, state, flakyPath string
		exit                   int
		result                 bool
	}{
		{"logs", "succeeded", "/api/jobs/fixture-job/logs", 0, false},
		{"terminal detail", "failed", "/api/jobs/fixture-job", 23, false},
		{"result detail", "succeeded", "/api/jobs/fixture-job", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const result = "accepted output\n"
			const manifest = "result.txt\n"
			digest := fmt.Sprintf("%x", sha256.Sum256([]byte(result)))
			manifestDigest := fmt.Sprintf("%x", sha256.Sum256([]byte(manifest)))
			var submits, readAttempts atomic.Int32
			queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == tc.flakyPath && readAttempts.Add(1) == 1 {
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprint(w, `{"code":"internal","error":"temporary read failure"}`)
					return
				}
				switch {
				case tc.result && r.Method == http.MethodPost && r.URL.Path == "/api/files/input-claims":
					fmt.Fprint(w, `{"id":"fixture-claim"}`)
				case tc.result && r.Method == http.MethodHead && r.URL.Path == "/api/files/blobs/"+manifestDigest:
					w.Header().Set("ETag", fmt.Sprintf("%q", manifestDigest))
					w.Header().Set("Content-Length", fmt.Sprint(len(manifest)))
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodPost && r.URL.Path == "/api/jobs":
					submits.Add(1)
					w.WriteHeader(http.StatusCreated)
					fmt.Fprint(w, `{"id":"fixture-job","state":"running"}`)
				case r.Method == http.MethodPost && r.URL.Path == "/api/wait":
					fmt.Fprintf(w, `{"jobs":[{"id":"fixture-job","state":%q,"revision":2}]}`, tc.state)
				case r.Method == http.MethodGet && r.URL.Path == "/api/jobs/fixture-job/logs":
					fmt.Fprint(w, "[]")
				case r.Method == http.MethodGet && r.URL.Path == "/api/jobs/fixture-job":
					if tc.result {
						fmt.Fprintf(w, `{"id":"fixture-job","state":"succeeded","output_refs":{"result.txt":{"sha256":%q,"size_bytes":%d}}}`, digest, len(result))
					} else {
						fmt.Fprint(w, `{"id":"fixture-job","state":"failed","execution_cause":{"class":"command_exit","exit_code":23}}`)
					}
				case tc.result && r.Method == http.MethodGet && r.URL.Path == "/api/files/blobs/"+digest:
					w.Header().Set("ETag", fmt.Sprintf("%q", digest))
					fmt.Fprint(w, result)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer queue.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			a := CLI{Out: io.Discard, Err: io.Discard, parentPID: os.Getppid()}
			args := []string{"--queue", queue.URL, "--token", "local-test-authority", "--wait", "--key", "fixture"}
			var out string
			if tc.result {
				out = t.TempDir()
				args = append(args, "--out", out, "--output", "result.txt")
			}
			err := a.run(ctx, append(args, "--", "true"))
			if got := ExitStatus(err); got != tc.exit {
				t.Fatalf("exit = %d, want %d (%v)", got, tc.exit, err)
			}
			if submits.Load() != 1 || readAttempts.Load() != 2 {
				t.Fatalf("submits = %d, read attempts = %d, want one submit and two reads", submits.Load(), readAttempts.Load())
			}
			if tc.result {
				got, err := os.ReadFile(filepath.Join(out, "result.txt"))
				if err != nil || string(got) != result {
					t.Fatalf("downloaded result = %q (%v), want %q", got, err, result)
				}
			}
		})
	}
}
