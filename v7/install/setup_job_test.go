package install

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

func TestSetupJobMustFinishOnThisWorker(t *testing.T) {
	const host = "new-worker"
	for _, tc := range []struct {
		name, failure string
		job           contract.Job
		cancel        bool
		lockedAccount bool
	}{
		{name: "completed here", job: contract.Job{State: contract.StateSucceeded, Machine: host}},
		{name: "completed elsewhere", job: contract.Job{State: contract.StateSucceeded, Machine: "other-worker"}, failure: "different computer"},
		{name: "unsafe layout", job: contract.Job{State: contract.StateQueued, Hold: &contract.Hold{Owner: contract.OwnerOperator}}, cancel: true,
			failure: "make /fixture/worker/service.log owner-only"},
		{name: "Seatbelt fallback", job: contract.Job{State: contract.StateFailed, Machine: host, ExitCode: new(setupJobWrongAccount)},
			lockedAccount: true, failure: "ran outside the locked job account pool"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cancelled atomic.Bool
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/policy", func(w http.ResponseWriter, _ *http.Request) {
				reply(w, contract.PolicyDocument{YAML: `version: 1
projects:
  default:
    allowed_machines: [other-worker]
  unavailable:
    classes:
      experiment:
        allowed_machines: [other-worker]
  work:
    weight: 1
`})
			})
			mux.HandleFunc("POST /api/jobs", func(w http.ResponseWriter, r *http.Request) {
				var spec contract.Spec
				if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
					t.Error(err)
					http.Error(w, "bad spec", http.StatusBadRequest)
					return
				}
				if !slices.Equal(spec.AllowedMachines, []string{host}) || !slices.Equal(spec.Run.Command, []string{"echo", "hello"}) ||
					spec.Project != "work" || spec.SubmissionKey == "" || spec.GiveUpAt == nil || spec.WallTime == "" {
					t.Errorf("setup did not submit a bounded job for this worker: %+v", spec)
				}
				job := tc.job
				job.ID = "setup-check"
				reply(w, job)
			})
			mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, _ *http.Request) {
				reply(w, contract.CompactStatus{Machines: []contract.CompactMachine{{ID: host, DarwinPlainJobFailure: tc.failure}}})
			})
			mux.HandleFunc("POST /api/jobs/cancel", func(w http.ResponseWriter, _ *http.Request) {
				cancelled.Store(true)
				reply(w, contract.Cancellation{})
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()
			l := Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}
			s := Setup{Layout: l, Node: contract.NodeConfig{Host: host, Queue: srv.URL}}
			s.Authorize(srv.URL, "fixture", "")
			if err := writeFile(s.Credentials(), []byte(contract.EnvToken+"=fixture\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := writeJSON(s.Config(), s.Node); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			err := s.checkSetupCommand(t.Context(), &out, []string{"echo", "hello"}, tc.lockedAccount)
			if tc.failure == "" {
				if err != nil || !strings.Contains(out.String(), "finished its setup job") {
					t.Fatalf("setup result: %v, %s", err, out.String())
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.failure) || strings.Contains(out.String(), "finished its setup job") {
				t.Fatalf("setup result: %v, %s", err, out.String())
			}
			if cancelled.Load() != tc.cancel {
				t.Fatalf("cancelled: %t, want %t", cancelled.Load(), tc.cancel)
			}
		})
	}
}
