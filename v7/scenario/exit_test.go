package scenario

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
)

func TestWorkerReportsCommandAndSidecarExits(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	control := t.TempDir()
	for _, sidecar := range []bool{false, true} {
		starts := filepath.Join(control, "command")
		s := command("sh", "-ec", "printf start >> \"$1\"; exit 37", l.marker, starts)
		s.Name = "failing command"
		wantStarts, wantCode := 1, "command_failed"
		if sidecar {
			starts = filepath.Join(control, "must-not-start")
			s.Run.Command[4] = starts
			s.Name = "failing sidecar"
			port := 0
			s.Run.Sidecars = []contract.Sidecar{{
				Name: "server", Port: &port, Readiness: &contract.Readiness{Path: "/", Timeout: "10s"},
				Command: []string{"sh", "-ec", "printf exited > sidecar-report; exit 13", l.marker},
			}}
			s.KeepOnFailure = []contract.KeepFile{{Path: "sidecar-report"}}
			wantStarts, wantCode = 0, "sidecar_failed"
		}
		j := l.submit(s)
		l.finishes(j.ID)
		got := l.job(j.ID)
		if got.State != contract.StateFailed || got.Starts != wantStarts || got.DiagnosticCode != wantCode {
			t.Fatalf("%s: %s attempt %d, %d starts, diagnostic %q", s.Name, got.State, got.Attempt, got.Starts, got.DiagnosticCode)
		}
		if sidecar {
			if _, err := os.Stat(starts); !os.IsNotExist(err) {
				t.Fatalf("main command ran after the sidecar exited: %v", err)
			}
			if ref := got.KeptFiles[got.Attempt]["sidecar-report"]; !ref.SameBytes(refOf("exited")) {
				t.Fatalf("the worker lost the sidecar report: %+v", ref)
			}
			continue
		}
		if got.Attempt != 1 || got.InfrastructureRetries != 0 || got.ExitCode == nil || *got.ExitCode != 37 {
			t.Fatalf("ordinary command exit: attempt %d, retries %d, exit %v", got.Attempt, got.InfrastructureRetries, got.ExitCode)
		}
		if data, err := os.ReadFile(starts); err != nil || string(data) != "start" {
			t.Fatalf("ordinary command start record: %q, %v", data, err)
		}
	}
}
