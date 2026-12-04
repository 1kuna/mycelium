package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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
	}{
		{"logs", "succeeded", "/api/jobs/fixture-job/logs", 0},
		{"terminal detail", "failed", "/api/jobs/fixture-job", 23},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var submits, readAttempts atomic.Int32
			queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == tc.flakyPath && readAttempts.Add(1) == 1 {
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprint(w, `{"code":"internal","error":"temporary read failure"}`)
					return
				}
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/api/jobs":
					submits.Add(1)
					w.WriteHeader(http.StatusCreated)
					fmt.Fprint(w, `{"id":"fixture-job","state":"running"}`)
				case r.Method == http.MethodPost && r.URL.Path == "/api/wait":
					fmt.Fprintf(w, `{"jobs":[{"id":"fixture-job","state":%q,"revision":2}]}`, tc.state)
				case r.Method == http.MethodGet && r.URL.Path == "/api/jobs/fixture-job/logs":
					fmt.Fprint(w, "[]")
				case r.Method == http.MethodGet && r.URL.Path == "/api/jobs/fixture-job":
					fmt.Fprint(w, `{"id":"fixture-job","state":"failed","execution_cause":{"class":"command_exit","exit_code":23}}`)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer queue.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			a := CLI{Out: io.Discard, Err: io.Discard, parentPID: os.Getppid()}
			err := a.run(ctx, []string{"--queue", queue.URL, "--token", "local-test-authority", "--wait", "--key", "fixture", "--", "true"})
			if got := ExitStatus(err); got != tc.exit {
				t.Fatalf("exit = %d, want %d (%v)", got, tc.exit, err)
			}
			if submits.Load() != 1 || readAttempts.Load() != 2 {
				t.Fatalf("submits = %d, read attempts = %d, want one submit and two reads", submits.Load(), readAttempts.Load())
			}
		})
	}
}
