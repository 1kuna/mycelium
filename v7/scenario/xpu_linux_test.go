package scenario

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/probe"
)

func TestWorkerDoesNotForceKillIntelJob(t *testing.T) {
	t.Parallel()
	var escalated atomic.Bool
	l := newLiveWithDevices(t, []probe.FakeDevice{{Platform: "xpu", MemoryGB: 32}, {Platform: "xpu", MemoryGB: 32}},
		func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/workers/checkin" {
					next.ServeHTTP(w, r)
					return
				}
				rec := httptest.NewRecorder()
				next.ServeHTTP(rec, r)
				for k, v := range rec.Header() {
					w.Header()[k] = v
				}
				var reply contract.CheckinReply
				if err := json.Unmarshal(rec.Body.Bytes(), &reply); rec.Code != http.StatusOK || err != nil {
					w.WriteHeader(rec.Code)
					_, _ = rec.Body.WriteTo(w)
					return
				}
				for i := range reply.Directives {
					d := &reply.Directives[i]
					if d.Action == contract.ActStop && d.Cause == contract.StopCancel {
						// Older queues could issue the escalation themselves.
						d.Action = contract.ActKill
						escalated.Store(true)
					}
				}
				if err := json.NewEncoder(w).Encode(reply); err != nil {
					t.Error(err)
				}
			})
		})
	control := t.TempDir()
	s := gpu("intel-cancel", 1)
	s.Needs.Platform.Required = []string{"xpu"}
	s.Needs.GPU = &contract.GPUSelection{Devices: []string{"xpu:1"}}
	s.RequirementReasons = map[string]string{"device": "exercise the second Intel card"}
	s.AllowedMachines = []string{"fake-1"}
	s.Run = contract.RunSpec{Command: []string{"python3", "-I", "-c", `
from pathlib import Path
import os, signal, sys, time
root = Path(sys.argv[1])
signal.signal(signal.SIGTERM, lambda *_: (root / "term").touch())
(root / "ready.tmp").write_text(os.environ["ZE_AFFINITY_MASK"])
(root / "ready.tmp").replace(root / "ready")
deadline = time.monotonic() + 40
while time.monotonic() < deadline and not (root / "finish").exists():
    time.sleep(0.02)
if (root / "term").exists() and (root / "finish").exists():
    (root / "exited").touch()
    sys.exit(143)
sys.exit(1)
`, control, l.marker}}
	j := l.submit(s)
	exists := func(file string) func() bool {
		return func() bool { _, err := os.Stat(filepath.Join(control, file)); return err == nil }
	}
	l.eventually("Intel job installed its TERM handler", exists("ready"))
	got := l.job(j.ID)
	selector, err := os.ReadFile(filepath.Join(control, "ready"))
	if err != nil || string(selector) != "1" || !slices.Equal(got.AllocatedDevices, []string{"xpu:1"}) {
		t.Fatalf("device placement: selector %q, devices %v, %v", selector, got.AllocatedDevices, err)
	}
	if _, err := l.c.CancelInProject(l.ctx, j.ID, s.Project); err != nil {
		t.Fatal(err)
	}
	l.eventually("escalated stop gives the process TERM", func() bool {
		if escalated.Load() && l.job(j.ID).ReleaseConfirmed && !exists("term")() {
			t.Fatal("worker released the process before it received TERM")
		}
		return escalated.Load() && exists("term")()
	})
	if err := os.WriteFile(filepath.Join(control, "finish"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	l.eventually("cancelled attempt releases", func() bool { return l.job(j.ID).ReleaseConfirmed })
	if got := l.job(j.ID); got.State != contract.StateCancelled || got.Attempt != 1 || !exists("exited")() {
		t.Fatalf("Intel process did not exit cooperatively: %s attempt %d", got.State, got.Attempt)
	}
}
