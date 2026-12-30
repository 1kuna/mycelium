package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestAttachedRunInterruptedAfterCompletion(t *testing.T) {
	for _, phase := range []string{"logs", "result"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var interrupted atomic.Bool
			const payload = "completed output"
			digest := fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
			mux := http.NewServeMux()
			mux.HandleFunc("POST /api/wait", func(w http.ResponseWriter, _ *http.Request) {
				send(w, contract.WaitReply{Jobs: []contract.WaitState{{ID: jobID, State: contract.StateSucceeded}}})
			})
			mux.HandleFunc("GET "+client.JobPath(jobID, "/logs"), func(w http.ResponseWriter, r *http.Request) {
				if phase == "logs" && interrupted.CompareAndSwap(false, true) {
					cancel()
					<-r.Context().Done()
					return
				}
				send(w, []contract.Log{})
			})
			mux.HandleFunc("GET "+client.JobPath(jobID), func(w http.ResponseWriter, _ *http.Request) {
				send(w, contract.Job{ID: jobID, State: contract.StateSucceeded, OutputRefs: contract.FileManifest{
					"answer.txt": {SHA256: digest, SizeBytes: int64(len(payload))},
				}})
			})
			mux.HandleFunc("GET /api/files/blobs/"+digest, func(w http.ResponseWriter, r *http.Request) {
				if phase == "result" && interrupted.CompareAndSwap(false, true) {
					w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
					fmt.Fprint(w, payload[:len(payload)/2])
					http.NewResponseController(w).Flush()
					cancel()
					<-r.Context().Done()
					return
				}
				fmt.Fprint(w, payload)
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			c, err := client.New(client.Config{Queue: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			out := filepath.Join(t.TempDir(), "output folder")
			err = (&authority{queue: server.URL}).follow(ctx, stdio{out: &stdout, err: &stderr}, c, contract.Job{ID: jobID}, contract.Spec{Project: "fixture", SubmissionKey: "same"}, true, false, out)
			var exit *exitError
			if !errors.As(err, &exit) || exit.code != exitDetached || !strings.Contains(err.Error(), jobID+" succeeded") ||
				!strings.Contains(err.Error(), "myce wait "+jobID+" '--out="+out+"'") {
				t.Fatalf("interrupted %s: %v", phase, err)
			}
			if _, err := os.Stat(filepath.Join(out, "answer.txt")); !os.IsNotExist(err) {
				t.Fatalf("interrupted retrieval published an output: %v", err)
			}
			t.Setenv(contract.EnvQueue, "")
			t.Setenv(contract.EnvJoin, "")
			for _, line := range strings.Split(err.Error(), "\n") {
				for _, prefix := range []string{"Resume with: ", "For logs: "} {
					command, ok := strings.CutPrefix(line, prefix)
					if !ok {
						continue
					}
					// Parse the actual shell command, then invoke the CLI in-process.
					encoded, err := exec.CommandContext(t.Context(), "sh", "-c", `myce() { printf '%s\0' "$@"; }; `+command).Output()
					if err != nil {
						t.Fatal(err)
					}
					args := strings.Split(strings.TrimSuffix(string(encoded), "\x00"), "\x00")
					stdout.Reset()
					stderr.Reset()
					if code := Main(args, strings.NewReader(""), &stdout, &stderr); code != 0 {
						t.Fatalf("%s exited %d: %s", command, code, &stderr)
					}
				}
			}
			if got, err := os.ReadFile(filepath.Join(out, "answer.txt")); err != nil || string(got) != payload {
				t.Fatalf("recovered result %q: %v", got, err)
			}
		})
	}
}
