package cli

import (
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestStatusDistinguishesPauseFromPlacement(t *testing.T) {
	f, url := newFake(t)
	j := contract.Job{
		ID: "demo", State: contract.StatePaused, Attempt: 3, Starts: 0,
		Reason: "waiting for memory",
		Hold: &contract.Hold{Kind: contract.ReasonPaused, Owner: contract.OwnerYou,
			Reason: "paused: checking inputs", Next: "myce resume demo"},
	}
	f.add(j)
	out, diagnostic, code := runCLI(t, url, "", "status", j.ID)
	if code != 0 || out != "demo paused · attempt 3. paused: checking inputs; next: myce resume demo\n" {
		t.Fatalf("status exit %d: %s %s", code, out, diagnostic)
	}
	at, _, ok := strings.Cut(strings.TrimPrefix(diagnostic, "client time "), " · ")
	observed, err := time.Parse(time.RFC3339, at)
	if !ok || err != nil || diagnostic != "client time "+at+" · starts 0 · owner consumer\n" {
		t.Fatalf("missing observation or owner action: %s", diagnostic)
	}
	if line := waitLine(contract.WaitState{ID: j.ID, State: j.State, Hold: j.Hold}); !strings.Contains(line, "myce resume demo") {
		t.Fatalf("paused wait: %s", line)
	}
	if _, diagnostic, code := runCLI(t, url, "", "status", j.ID, "--json"); code != 0 || diagnostic != "" {
		t.Fatalf("structured status exit %d: %s", code, diagnostic)
	}
	j.State = contract.StateQueued
	j.Hold = &contract.Hold{Kind: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium}
	if got := jobGuidance(j, observed); got != "client time "+at+" · starts 0 · owner mycelium" {
		t.Fatalf("placement wait: %s", got)
	}
}

func TestStatusShowsPrewarmErrorBeforeFirstAttempt(t *testing.T) {
	f, url := newFake(t)
	const tail = "Timeout (300s) when waiting for lock"
	seconds := 2.5
	cause := &contract.Cause{
		Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
		DetailCode: contract.BuildDiagnosticLockTimeout, BuildSeconds: &seconds,
		Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticLockTimeout) + " (exit 1)",
	}
	f.add(contract.Job{ID: "demo", State: contract.StateQueued, ExecutionCause: cause,
		Hold: &contract.Hold{Kind: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium}})
	f.logs["demo"] = []contract.Log{{Seq: 1, Text: tail}}
	out, diagnostic, code := runCLI(t, url, "", "status", "demo")
	if code != 0 || !strings.Contains(out, cause.DetailCode) || !strings.Contains(out, cause.Reason) || !strings.Contains(out, "2.5s") || strings.Contains(out, tail) {
		t.Fatalf("prewarm status exit %d: %s %s", code, out, diagnostic)
	}
	out, diagnostic, code = runCLI(t, url, "", "logs", "demo")
	if code != 0 || !strings.Contains(out, tail) || !strings.Contains(out, "attempt 0") {
		t.Fatalf("prewarm logs exit %d: %s %s", code, out, diagnostic)
	}
	// An older worker still sends a generic disk message alongside the
	// more specific class indicating that it already resized the request.
	cause = &contract.Cause{Operation: "environment", Class: contract.BuildReservationGrew, Code: contract.CauseEnvironmentBuildFailed,
		DetailCode: contract.BuildDiagnosticDiskLimit, BuildSeconds: &seconds, Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticDiskLimit)}
	f.add(contract.Job{ID: "growth", State: contract.StateQueued, ExecutionCause: cause})
	out, diagnostic, code = runCLI(t, url, "", "status", "growth")
	if code != 0 || !strings.Contains(out, "larger staging reservation") || !strings.Contains(out, "retry") ||
		!strings.Contains(out, "2.5s") || strings.Contains(out, cause.Reason) || strings.Contains(out, "Environment failure") {
		t.Fatalf("staging correction exit %d: %s %s", code, out, diagnostic)
	}
}

func TestStatusShowsPrivateInstallReason(t *testing.T) {
	f, url := newFake(t)
	const reason = "installing the environment for this attempt only: environment images require exact Python pins, with SHA-256 hashes for packages from outside PyPI and PyTorch and full Git commits"
	f.add(contract.Job{ID: "demo", State: contract.StateRunning, Attempt: 1, EnvironmentView: &contract.EnvironmentView{Reason: reason}})
	out, diagnostic, code := runCLI(t, url, "", "status", "demo")
	if code != 0 || !strings.Contains(out, "Environment: "+reason) {
		t.Fatalf("status exit %d: %s %s", code, out, diagnostic)
	}
}

func TestFailedJobGuidance(t *testing.T) {
	f, url := newFake(t)
	f.add(contract.Job{ID: "downstream", State: contract.StateFailed, Reason: "producer failed", DiagnosticCode: "upstream_failed"})
	j := contract.Job{ID: "demo", State: contract.StateFailed, Attempt: 1, DiagnosticCode: "input_not_found",
		Reason: "launch refused (input_not_found): missing input; fix and resubmit"}
	f.add(j)
	_, diagnostic, code := runCLI(t, url, "", "status", "downstream")
	if code != 0 || diagnostic != "next: repair or rerun the upstream job and resubmit using its accepted outputs\n" {
		t.Fatalf("failure exit %d: %s", code, diagnostic)
	}
	out, diagnostic, code := runCLI(t, url, "", "status", j.ID)
	if code != 0 || !strings.Contains(out, "failed · attempt 1. "+j.Reason) || !strings.Contains(diagnostic, "next: read myce logs demo") {
		t.Fatalf("refused launch exit %d: %s %s", code, out, diagnostic)
	}
	j.Spec.Logs = "none"
	if strings.Contains(j.FailureAction(), "logs") {
		t.Fatal(j.FailureAction())
	}
	j = contract.Job{ID: "redirected", State: contract.StateRunning, Attempt: 2}
	f.add(j)
	f.finish = func(job *contract.Job) {
		job.State = contract.StateFailed
		job.KeptFiles = map[int]contract.FileManifest{2: {"trace.txt": f.put("detail")}}
	}
	const recovery = "myce result redirected --attempt 2 --out DIR"
	for _, args := range [][]string{{"logs", j.ID, "--follow"}, {"logs", j.ID}, {"status", j.ID}} {
		out, diagnostic, code := runCLI(t, url, "", args...)
		if code != 0 || strings.Count(diagnostic, recovery) != 1 || args[0] == "logs" && out != "" {
			t.Fatalf("%v exit %d: %q %q", args, code, out, diagnostic)
		}
	}
	if _, diagnostic, code := runCLI(t, url, "", "logs", j.ID, "--after", "4"); code != 0 || diagnostic != "" {
		t.Fatalf("resume exit %d: %q", code, diagnostic)
	}
	f.logs[j.ID] = []contract.Log{{Seq: 1, Attempt: 2, Text: "details"}}
	if out, diagnostic, code := runCLI(t, url, "", "logs", j.ID); code != 0 || diagnostic != "" || out != "[attempt 2]\ndetails\n" {
		t.Fatalf("logs exit %d: %q %q", code, out, diagnostic)
	}
	f.jobs[j.ID].Spec.Logs = "none"
	if out, diagnostic, code := runCLI(t, url, "", "logs", j.ID); code != 0 || !strings.Contains(diagnostic, recovery) || strings.Contains(out, "details") {
		t.Fatalf("disabled exit %d: %q %q", code, out, diagnostic)
	}
	f.jobs[j.ID].FilesExpired = true
	if _, diagnostic, code := runCLI(t, url, "", "logs", j.ID); code != 0 || diagnostic != "" {
		t.Fatalf("expired exit %d: %q", code, diagnostic)
	}
}

func TestAttachedFailureShowsCauseOnceAndKeepsExitCode(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	f.finish = func(j *contract.Job) {
		j.State, j.Attempt, j.ExitCode = contract.StateFailed, 1, ptr(3)
		j.Reason = "input was empty"
	}
	out, diagnostic, code := runCLI(t, url, "", "run", "--wait", "--", "false")
	if code != 3 || out != "" || strings.Count(diagnostic, "input was empty") != 1 ||
		!strings.Contains(diagnostic, "next: read myce logs "+jobID) {
		t.Fatalf("attached failure exit %d: %q %q", code, out, diagnostic)
	}
}
