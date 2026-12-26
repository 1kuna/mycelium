package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

func TestCancelWaitSeesReleaseBeforeItsFirstJobRead(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		t.Run(map[bool]string{false: "by ID", true: "by key"}[keyed], func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/jobs/" + jobID + "/cancel", "/api/jobs/cancel":
					release := "confirmed"
					if calls.Add(1) == 1 {
						release = "pending"
					}
					_ = json.NewEncoder(w).Encode(contract.Cancellation{JobID: ptr(jobID), State: "cancelled", WillNotRun: true, Release: &release})
				case "/api/jobs/" + jobID:
					// The worker released the job before this revision was read.
					_ = json.NewEncoder(w).Encode(contract.Job{ID: jobID, Revision: 2, State: contract.StateCancelled})
				case "/api/wait":
					t.Error("wait requested an update after the release revision")
					_ = json.NewEncoder(w).Encode(contract.WaitReply{})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			args := []string{"cancel", "--wait", "--timeout", "1s"}
			if keyed {
				args = append(args, "--project", "demo", "--key", "once")
			} else {
				args = append(args, jobID)
			}
			out, diagnostic, code := runCLI(t, srv.URL, "", args...)
			if code != 0 || !strings.Contains(out, `"release":"confirmed"`) {
				t.Fatalf("cancel exited %d: %s%s", code, out, diagnostic)
			}
		})
	}
}
